use clap::Parser;
use datafusion_distributed::Worker;
use datafusion_distributed::grpc::ServerExt;
use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tonic::transport::Server;

#[derive(Parser)]
#[command(name = "localhost_worker", about = "A localhost DataFusion worker")]
struct Args {
    #[arg(default_value = "8080")]
    port: u16,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();

    Server::builder()
        .with_distributed_datafusion_defaults()
        .add_service(Worker::default().into_worker_server())
        .serve(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), args.port))
        .await?;

    Ok(())
}
