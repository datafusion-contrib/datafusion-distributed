mod tests {
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bytes::Bytes;
    use datafusion::common::{DataFusionError, Result};
    use datafusion::execution::TaskContext;
    use datafusion_distributed::DistributedExt;
    use datafusion_distributed_iceberg::{FileIOCodec, IcebergExt, IcebergIntegrationOptions};
    use datafusion_distributed_iceberg_test_tools::{IcebergTestHarness, create_taxi_table};
    use futures::stream::BoxStream;
    use iceberg::io::{
        FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorageFactory,
        OutputFile, Storage, StorageConfig, StorageFactory,
    };
    use serde::{Deserialize, Serialize};
    use tokio::runtime::{Builder, Handle, Id};

    #[test]
    fn eager_workers_read_parquet_footers_on_the_configured_io_runtime() -> Result<()> {
        let query = Builder::new_current_thread().enable_all().build()?;
        let io = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let cpu = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let reads = Arc::new(Mutex::new(Vec::new()));
        let observed = reads.clone();
        let runtime = iceberg::Runtime::new_with_split(&io, &cpu);

        query.block_on(async {
            let (_, rows) = IcebergTestHarness::builder()
                .with_session_extension(move |state| {
                    let factory = Arc::new(ObservedFactory {
                        reads: observed.clone(),
                    });
                    state.with_iceberg_integration(IcebergIntegrationOptions {
                        storage_factory: factory.clone(),
                        iceberg_runtime: runtime.clone(),
                        // Reattach the process-local recorder through upstream's hook.
                        file_io_codec: Some(factory),
                    })
                })
                .with_table(create_taxi_table().await?)
                .with_workers(3)
                .configure_session(|state| {
                    state.with_distributed_file_scan_config_bytes_per_partition(1)
                })?
                .query("SELECT MAX(vendor_id) AS vendor FROM taxi")
                .await?;
            insta::assert_snapshot!(rows, @r"
            +--------+
            | vendor |
            +--------+
            | 2      |
            +--------+
            ");
            Ok::<_, DataFusionError>(())
        })?;

        // Each of the seven files opens on the supplied I/O runtime after worker
        // decoding. This observes footer reads, not all subsequent data reads.
        let reads = reads.lock().unwrap();
        assert_eq!(reads.len(), 7);
        assert_ne!(io.handle().id(), query.handle().id());
        assert_ne!(io.handle().id(), cpu.handle().id());
        assert!(reads.iter().all(|id| *id == io.handle().id()), "{reads:?}");
        Ok(())
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct ObservedFactory {
        #[serde(skip)]
        reads: Arc<Mutex<Vec<Id>>>,
    }

    impl FileIOCodec for ObservedFactory {
        fn try_encode(&self, _file_io: &FileIO, _buf: &mut Vec<u8>) -> Result<()> {
            Ok(())
        }

        fn try_decode(&self, _buf: &[u8], _ctx: &TaskContext) -> Result<FileIO> {
            Ok(FileIOBuilder::new(Arc::new(self.clone())).build())
        }
    }

    #[typetag::serde]
    impl StorageFactory for ObservedFactory {
        fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
            Ok(Arc::new(ObservedStorage {
                inner: LocalFsStorageFactory.build(config)?,
                reads: self.reads.clone(),
            }))
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct ObservedStorage {
        inner: Arc<dyn Storage>,
        #[serde(skip)]
        reads: Arc<Mutex<Vec<Id>>>,
    }

    #[async_trait]
    #[typetag::serde]
    impl Storage for ObservedStorage {
        async fn exists(&self, path: &str) -> iceberg::Result<bool> {
            self.inner.exists(path).await
        }
        async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
            self.inner.metadata(path).await
        }
        async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
            self.inner.read(path).await
        }
        async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
            let reader = self.inner.reader(path).await?;
            if path.ends_with(".parquet") {
                Ok(Box::new(ObservedRead {
                    inner: reader,
                    reads: self.reads.clone(),
                    first_read: AtomicBool::new(true),
                }))
            } else {
                Ok(reader)
            }
        }
        async fn write(&self, path: &str, bytes: Bytes) -> iceberg::Result<()> {
            self.inner.write(path, bytes).await
        }
        async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
            self.inner.writer(path).await
        }
        async fn delete(&self, path: &str) -> iceberg::Result<()> {
            self.inner.delete(path).await
        }
        async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
            self.inner.delete_prefix(path).await
        }
        async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
            self.inner.delete_stream(paths).await
        }
        fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
            Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
        }
        fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
            self.inner.new_output(path)
        }
    }

    struct ObservedRead {
        inner: Box<dyn FileRead>,
        reads: Arc<Mutex<Vec<Id>>>,
        first_read: AtomicBool,
    }

    #[async_trait]
    impl FileRead for ObservedRead {
        async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
            // The first range request loads the footer during Parquet opening.
            if self.first_read.swap(false, Ordering::Relaxed) {
                self.reads.lock().unwrap().push(Handle::current().id());
            }
            self.inner.read(range).await
        }
    }
}
