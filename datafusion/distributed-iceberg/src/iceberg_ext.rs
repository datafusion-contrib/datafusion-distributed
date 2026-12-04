use std::sync::Arc;

use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::DistributedExt;
use delegate::delegate;
use iceberg::io::StorageFactory;
use iceberg_datafusion::{
    DataFileConcurrencyLimit, IcebergDataFusionConfig, IcebergTableProviderOptions,
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

use crate::IcebergTableProviderFactory;
use crate::distributed_desired_task_count_handler::iceberg_desired_task_count;
use crate::distributed_scale_up_handler::iceberg_scale_up;
use crate::{IcebergCodec, IcebergFileIOCodec};

/// Configuration required to register the Iceberg SQL integration.
#[derive(Clone)]
pub struct IcebergIntegrationOptions {
    /// Builds storage implementations for table metadata and data files.
    pub storage_factory: Arc<dyn StorageFactory>,
    /// Executes Iceberg IO-bound and CPU-bound work.
    ///
    /// Construct this from the application's Tokio runtime with
    /// [`iceberg::Runtime::new`] or [`iceberg::Runtime::new_with_split`].
    pub iceberg_runtime: iceberg::Runtime,
    /// Optional file IO codec, registered identically on coordinators and workers.
    pub file_io_codec: Option<Arc<dyn IcebergFileIOCodec>>,
}

impl Default for IcebergIntegrationOptions {
    fn default() -> Self {
        Self {
            storage_factory: Arc::new(OpenDalResolvingStorageFactory::new()),
            iceberg_runtime: iceberg::Runtime::current(),
            file_io_codec: None,
        }
    }
}

/// Extends DataFusion session types with the Iceberg integration and its
/// configuration.
pub trait IcebergExt: Sized {
    /// Registers the `ICEBERG` table provider factory and the default Iceberg
    /// configuration.
    fn set_iceberg_integration(&mut self, options: IcebergIntegrationOptions);

    /// Registers the `ICEBERG` table provider factory and the default Iceberg
    /// configuration.
    fn with_iceberg_integration(self, options: IcebergIntegrationOptions) -> Self;

    /// Sets the maximum number of Iceberg data files read concurrently.
    fn set_iceberg_data_file_concurrency_limit(&mut self, limit: usize);

    /// Sets the maximum number of Iceberg data files read concurrently.
    fn with_iceberg_data_file_concurrency_limit(self, limit: usize) -> Self;

    /// Sets DataFusion Parquet pruning for Iceberg and other Parquet readers.
    fn set_iceberg_row_group_filtering_enabled(&mut self, enabled: bool);

    /// Sets DataFusion Parquet pruning for Iceberg and other Parquet readers.
    fn with_iceberg_row_group_filtering_enabled(self, enabled: bool) -> Self;

    /// Sets DataFusion page-index selection for Iceberg and other Parquet readers.
    fn set_iceberg_row_selection_enabled(&mut self, enabled: bool);

    /// Sets DataFusion page-index selection for Iceberg and other Parquet readers.
    fn with_iceberg_row_selection_enabled(self, enabled: bool) -> Self;

    /// Enables upstream assigned-file column statistics.
    fn set_iceberg_column_stats_enabled(&mut self, enabled: bool);
    /// Enables upstream assigned-file column statistics.
    fn with_iceberg_column_stats_enabled(self, enabled: bool) -> Self;
}

trait IcebergConfigExt {
    fn set_iceberg_data_file_concurrency_limit(&mut self, limit: usize);
    fn set_iceberg_row_group_filtering_enabled(&mut self, enabled: bool);
    fn set_iceberg_row_selection_enabled(&mut self, enabled: bool);
    fn set_iceberg_column_stats_enabled(&mut self, enabled: bool);
}

impl IcebergConfigExt for SessionConfig {
    fn set_iceberg_data_file_concurrency_limit(&mut self, limit: usize) {
        iceberg_config_mut(self)
            .execution
            .data_file_concurrency_limit = DataFileConcurrencyLimit::Fixed(limit);
    }

    fn set_iceberg_row_group_filtering_enabled(&mut self, enabled: bool) {
        self.options_mut().execution.parquet.pruning = enabled;
    }

    fn set_iceberg_row_selection_enabled(&mut self, enabled: bool) {
        self.options_mut().execution.parquet.enable_page_index = enabled;
    }

    fn set_iceberg_column_stats_enabled(&mut self, enabled: bool) {
        iceberg_config_mut(self).execution.column_stats_enabled = enabled;
    }
}

fn iceberg_config_mut(config: &mut SessionConfig) -> &mut IcebergDataFusionConfig {
    if config
        .options()
        .extensions
        .get::<IcebergDataFusionConfig>()
        .is_none()
    {
        let mut iceberg = IcebergDataFusionConfig::default();
        iceberg.execution.data_file_concurrency_limit = DataFileConcurrencyLimit::Fixed(8);
        config.options_mut().extensions.insert(iceberg);
    }
    config
        .options_mut()
        .extensions
        .get_mut::<IcebergDataFusionConfig>()
        .expect("IcebergDataFusionConfig was inserted above")
}

const TABLE_FACTORY_IDENTIFIER: &str = "ICEBERG";

fn set_iceberg_integration(state: &mut SessionState, options: IcebergIntegrationOptions) {
    iceberg_config_mut(state.config_mut())
        .execution
        .eager_file_planning = true;
    let mut codec = IcebergCodec::new(
        Arc::clone(&options.storage_factory),
        options.iceberg_runtime.clone(),
    );
    if let Some(custom) = options.file_io_codec {
        codec = codec.with_file_io_codec(custom);
    }
    state.table_factories_mut().insert(
        TABLE_FACTORY_IDENTIFIER.to_string(),
        Arc::new(
            IcebergTableProviderFactory::new_with_storage_factory(options.storage_factory)
                .with_table_options(IcebergTableProviderOptions {
                    runtime: Some(options.iceberg_runtime),
                    read_only: true,
                }),
        ),
    );
    state.set_distributed_desired_task_count_handler(iceberg_desired_task_count);
    state.set_distributed_scale_up_leaf_node_handler(iceberg_scale_up);
    state.set_distributed_user_codec(codec);
}

impl IcebergExt for SessionStateBuilder {
    fn set_iceberg_integration(&mut self, options: IcebergIntegrationOptions) {
        iceberg_config_mut(self.config().get_or_insert_default())
            .execution
            .eager_file_planning = true;
        let mut codec = IcebergCodec::new(
            Arc::clone(&options.storage_factory),
            options.iceberg_runtime.clone(),
        );
        if let Some(custom) = options.file_io_codec {
            codec = codec.with_file_io_codec(custom);
        }
        self.table_factories().get_or_insert_default().insert(
            TABLE_FACTORY_IDENTIFIER.to_string(),
            Arc::new(
                IcebergTableProviderFactory::new_with_storage_factory(options.storage_factory)
                    .with_table_options(IcebergTableProviderOptions {
                        runtime: Some(options.iceberg_runtime),
                        read_only: true,
                    }),
            ),
        );
        self.set_distributed_desired_task_count_handler(iceberg_desired_task_count);
        // Same hooks as SessionState, registered before the builder creates the state.
        self.set_distributed_scale_up_leaf_node_handler(iceberg_scale_up);
        self.set_distributed_user_codec(codec);
    }

    delegate! {
        to self.config().get_or_insert_default() {
            fn set_iceberg_data_file_concurrency_limit(&mut self, limit: usize);
            fn set_iceberg_row_group_filtering_enabled(&mut self, enabled: bool);
            fn set_iceberg_row_selection_enabled(&mut self, enabled: bool);
            fn set_iceberg_column_stats_enabled(&mut self, enabled: bool);
        }

        to self {
            #[call(set_iceberg_integration)]
            #[expr($;self)]
            fn with_iceberg_integration(mut self, options: IcebergIntegrationOptions) -> Self;

            #[call(set_iceberg_data_file_concurrency_limit)]
            #[expr($;self)]
            fn with_iceberg_data_file_concurrency_limit(mut self, limit: usize) -> Self;

            #[call(set_iceberg_row_group_filtering_enabled)]
            #[expr($;self)]
            fn with_iceberg_row_group_filtering_enabled(mut self, enabled: bool) -> Self;

            #[call(set_iceberg_row_selection_enabled)]
            #[expr($;self)]
            fn with_iceberg_row_selection_enabled(mut self, enabled: bool) -> Self;

            #[call(set_iceberg_column_stats_enabled)]
            #[expr($;self)]
            fn with_iceberg_column_stats_enabled(mut self, enabled: bool) -> Self;
        }
    }
}

impl IcebergExt for SessionState {
    fn set_iceberg_integration(&mut self, options: IcebergIntegrationOptions) {
        set_iceberg_integration(self, options);
    }

    delegate! {
        to self.config_mut() {
            fn set_iceberg_data_file_concurrency_limit(&mut self, limit: usize);
            fn set_iceberg_row_group_filtering_enabled(&mut self, enabled: bool);
            fn set_iceberg_row_selection_enabled(&mut self, enabled: bool);
            fn set_iceberg_column_stats_enabled(&mut self, enabled: bool);
        }

        to self {
            #[call(set_iceberg_integration)]
            #[expr($;self)]
            fn with_iceberg_integration(mut self, options: IcebergIntegrationOptions) -> Self;

            #[call(set_iceberg_data_file_concurrency_limit)]
            #[expr($;self)]
            fn with_iceberg_data_file_concurrency_limit(mut self, limit: usize) -> Self;

            #[call(set_iceberg_row_group_filtering_enabled)]
            #[expr($;self)]
            fn with_iceberg_row_group_filtering_enabled(mut self, enabled: bool) -> Self;

            #[call(set_iceberg_row_selection_enabled)]
            #[expr($;self)]
            fn with_iceberg_row_selection_enabled(mut self, enabled: bool) -> Self;

            #[call(set_iceberg_column_stats_enabled)]
            #[expr($;self)]
            fn with_iceberg_column_stats_enabled(mut self, enabled: bool) -> Self;
        }
    }
}

impl IcebergExt for SessionContext {
    delegate! {
        to self.state_ref().write() {
            fn set_iceberg_integration(&mut self, options: IcebergIntegrationOptions);
            fn set_iceberg_data_file_concurrency_limit(&mut self, limit: usize);
            fn set_iceberg_row_group_filtering_enabled(&mut self, enabled: bool);
            fn set_iceberg_row_selection_enabled(&mut self, enabled: bool);
            fn set_iceberg_column_stats_enabled(&mut self, enabled: bool);
        }

        to self {
            #[call(set_iceberg_integration)]
            #[expr($;self)]
            fn with_iceberg_integration(mut self, options: IcebergIntegrationOptions) -> Self;

            #[call(set_iceberg_data_file_concurrency_limit)]
            #[expr($;self)]
            fn with_iceberg_data_file_concurrency_limit(mut self, limit: usize) -> Self;

            #[call(set_iceberg_row_group_filtering_enabled)]
            #[expr($;self)]
            fn with_iceberg_row_group_filtering_enabled(mut self, enabled: bool) -> Self;

            #[call(set_iceberg_row_selection_enabled)]
            #[expr($;self)]
            fn with_iceberg_row_selection_enabled(mut self, enabled: bool) -> Self;

            #[call(set_iceberg_column_stats_enabled)]
            #[expr($;self)]
            fn with_iceberg_column_stats_enabled(mut self, enabled: bool) -> Self;
        }
    }
}
