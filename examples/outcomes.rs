//! List a venue's open HIP-4 markets: every registered outcome and question,
//! following the cursor through every page.
//!
//! ```sh
//! HYDROMANCER_API_KEY=… cargo run --example outcomes --features client -- out
//! ```
//!
//! Without a venue argument it lists every venue's markets.

use outcome_hydromancer_rs::{Client, Network};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = std::env::var("HYDROMANCER_API_KEY").map_err(|_| "set HYDROMANCER_API_KEY")?;
    let venue = std::env::args().nth(1);
    let client = Client::new(Network::Mainnet, key)?;

    let open = client.all_registered_outcomes(venue.as_deref()).await?;
    for question in &open.questions {
        let name = question.name.as_deref().unwrap_or("-");
        println!(
            "question {} {name}: {} named outcomes, fallback {:?}",
            question.question_id,
            question.named_outcomes.len(),
            question.fallback_outcome
        );
    }
    for outcome in &open.outcomes {
        let venue = outcome.deployer_venue.as_deref().unwrap_or("-");
        let description = outcome.description.as_deref().unwrap_or("");
        let registered = outcome.registered_at.map_or(0, |at| at.time_ms);
        println!(
            "outcome {} [{venue}] registered {registered}: {description}",
            outcome.outcome_id
        );
    }
    println!(
        "{} open outcomes, {} questions",
        open.outcomes.len(),
        open.questions.len()
    );
    Ok(())
}
