use figment::Figment;

#[tokio::main]
async fn main() -> Result<(), figment::Error> {
    Figment::new().extract::<()>()?;
    Ok(())
}
