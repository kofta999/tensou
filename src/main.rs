#![cfg_attr(feature = "gui", windows_subsystem = "windows")]
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tensou_cli::run().await?;

    Ok(())
}
