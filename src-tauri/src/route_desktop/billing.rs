use crate::proxy::usage::calculator::ModelPricing;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LinePricing {
    pub input: String,
    pub output: String,
    pub cache_read: String,
    pub cache_creation: String,
    pub reasoning: Option<String>,
    pub usd_rate: String,
}

impl LinePricing {
    /// Values are in the quoted currency per million tokens; usd_rate is
    /// USD per unit of that currency.
    pub(crate) fn rates(&self) -> Result<(ModelPricing, Decimal, Option<Decimal>), String> {
        fn parse(raw: &str) -> Result<Decimal, String> {
            Ok(Decimal::from_str(raw.trim())
                .ok()
                .filter(|number| {
                    *number >= Decimal::ZERO
                        && *number <= Decimal::from(1_000_000)
                        && number.scale() <= 10
                })
                .ok_or("价格和汇率须为 0–1,000,000 之间的数字，最多 10 位小数。")?)
        }
        let pricing = ModelPricing {
            input_cost_per_million: parse(&self.input)?,
            output_cost_per_million: parse(&self.output)?,
            cache_read_cost_per_million: parse(&self.cache_read)?,
            cache_creation_cost_per_million: parse(&self.cache_creation)?,
        };
        let rate = parse(&self.usd_rate)?;
        if rate.is_zero() {
            return Err("美元换算率须大于 0。".into());
        }
        let reasoning = self.reasoning.as_deref().map(parse).transpose()?;
        Ok((pricing, rate, reasoning))
    }
}
