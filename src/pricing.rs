use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

// USD per million tokens, verified 2026-09-30. Update these together with the date.
// https://developers.openai.com/api/docs/pricing
// https://developers.openai.com/api/docs/models/gpt-4.1[-mini|-nano]
// https://developers.openai.com/api/docs/models/gpt-6-sol
// Cache accounting: https://developers.openai.com/api/docs/guides/prompt-caching
const PRICING_DATE: &str = "2026-09-30";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CostEstimate {
    pub usd: Option<f64>,
    pub note: String,
    pub pricing_date: String,
}

pub fn estimate(
    base_url: &str,
    requested_model: &str,
    requested_tier: Option<&str>,
    response: Option<&Value>,
) -> CostEstimate {
    let result = calculate(base_url, requested_model, requested_tier, response);
    CostEstimate {
        usd: result.as_ref().ok().copied(),
        note: result
            .err()
            .unwrap_or("Estimated USD at public token rates; excludes taxes and account discounts.")
            .to_string(),
        pricing_date: PRICING_DATE.to_string(),
    }
}

fn calculate(
    base_url: &str,
    requested_model: &str,
    requested_tier: Option<&str>,
    response: Option<&Value>,
) -> Result<f64, &'static str> {
    let url = Url::parse(base_url).map_err(|_| "Unknown provider pricing.")?;
    if url.host_str() != Some("api.openai.com") {
        return Err("Pricing is available only for the standard OpenAI endpoint.");
    }
    let response = response.ok_or("No response usage available.")?;
    let model = response
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(requested_model);
    // Never use broad prefix matches: e.g. a pro or fine-tuned model has different rates.
    let (input_rate, cached_rate, write_rate, output_rate, long_context) = match model {
        "gpt-4.1" | "gpt-4.1-2025-04-14" => (2.0, 0.5, 2.0, 8.0, false),
        "gpt-4.1-mini" | "gpt-4.1-mini-2025-04-14" => (0.4, 0.1, 0.4, 1.6, false),
        "gpt-4.1-nano" | "gpt-4.1-nano-2025-04-14" => (0.1, 0.025, 0.1, 0.4, false),
        "gpt-6-astra" => (10.0, 1.0, 12.5, 50.0, true),
        "gpt-6-sol" => (2.0, 0.2, 2.5, 10.0, true),
        "gpt-6.1-sol" => (2.0, 0.1, 2.5, 10.0, true),
        "gpt-6-luna" => (0.1, 0.01, 0.125, 0.5, true),
        _ => return Err("No verified pricing for this model."),
    };
    let tier = response
        .get("service_tier")
        .and_then(Value::as_str)
        .or(requested_tier)
        .unwrap_or("default");
    let tier_multiplier = match tier {
        "default" | "auto" => 1.0,
        "flex" if long_context => 0.5,
        "priority" | "fast" if long_context => 2.0,
        "ultrafast" if model == "gpt-6-astra" => 6.0,
        _ => return Err("No verified pricing for this service tier."),
    };
    if response
        .get("output")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|item| {
                !matches!(
                    item.get("type").and_then(Value::as_str),
                    Some("message" | "reasoning" | "function_call" | "custom_tool_call")
                )
            })
        })
    {
        return Err("This response uses tools with costs not covered by the estimate.");
    }
    let usage = response
        .get("usage")
        .ok_or("No response usage available.")?;
    let input = usage
        .get("input_tokens")
        .and_then(Value::as_u64)
        .ok_or("Missing input token count.")?;
    let output = usage
        .get("output_tokens")
        .and_then(Value::as_u64)
        .ok_or("Missing output token count.")?;
    let cached = detail_tokens(usage, "cached_tokens")?;
    let writes = detail_tokens(usage, "cache_write_tokens")?;
    let ordinary = input
        .checked_sub(cached)
        .and_then(|n| n.checked_sub(writes))
        .ok_or("Invalid cache token counts.")?;
    let long = long_context && input > 272_000;
    let input_multiplier = if long { 2.0 } else { 1.0 };
    let output_multiplier = if long { 1.5 } else { 1.0 };
    // Reasoning tokens are already included in output_tokens. Cached and written
    // tokens are subsets of input_tokens, so charge each input token exactly once.
    Ok(
        ((ordinary as f64 * input_rate + cached as f64 * cached_rate + writes as f64 * write_rate)
            * input_multiplier
            + output as f64 * output_rate * output_multiplier)
            * tier_multiplier
            / 1_000_000.0,
    )
}

fn detail_tokens(usage: &Value, key: &str) -> Result<u64, &'static str> {
    match usage
        .get("input_tokens_details")
        .and_then(|details| details.get(key))
    {
        None | Some(Value::Null) => Ok(0),
        Some(value) => value.as_u64().ok_or("Invalid cache token counts."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn response(model: &str, input: u64, cached: u64, writes: u64, output: u64) -> Value {
        json!({"model": model, "service_tier": "default", "output": [], "usage": {
            "input_tokens": input, "output_tokens": output,
            "input_tokens_details": {"cached_tokens": cached, "cache_write_tokens": writes},
            "output_tokens_details": {"reasoning_tokens": output / 2}
        }})
    }

    fn cost(value: &Value) -> f64 {
        calculate("https://api.openai.com/v1/", "fallback", None, Some(value)).unwrap()
    }

    #[test]
    fn cached_input_is_discounted_and_reasoning_is_not_added_twice() {
        let value = response("gpt-4.1-mini-2025-04-14", 1000, 800, 0, 100);
        // 200 * .40 + 800 * .10 + 100 * 1.60 dollars per million tokens.
        assert!((cost(&value) - 0.00032).abs() < 1e-12);
    }

    #[test]
    fn cache_writes_and_long_context_use_their_own_rates() {
        let value = response("gpt-6-luna", 1000, 600, 100, 200);
        assert!((cost(&value) - 0.0001485).abs() < 1e-12);
        let short = response("gpt-6-luna", 272_000, 0, 0, 100);
        let long = response("gpt-6-luna", 272_001, 0, 0, 100);
        assert!((cost(&short) - 0.02725).abs() < 1e-12);
        assert!((cost(&long) - 0.0544752).abs() < 1e-12);
    }

    #[test]
    fn actual_response_tier_overrides_requested_tier() {
        let mut value = response("gpt-6.1-sol", 1000, 0, 0, 100);
        let standard = cost(&value);
        let from_response = calculate(
            "https://api.openai.com/v1/",
            "gpt-6.1-sol",
            Some("fast"),
            Some(&value),
        )
        .unwrap();
        assert_eq!(from_response, standard);
        for (tier, factor) in [("flex", 0.5), ("fast", 2.0), ("priority", 2.0)] {
            value["service_tier"] = json!(tier);
            assert!((cost(&value) - standard * factor).abs() < 1e-12);
        }
    }

    #[test]
    fn unsupported_or_missing_usage_remains_unpriced() {
        for model in ["unknown", "gpt-6-sol-pro", "ft:gpt-4.1-mini:custom"] {
            assert!(estimate(
                "https://api.openai.com/v1/",
                model,
                None,
                Some(&response(model, 100, 0, 0, 20))
            )
            .usd
            .is_none());
        }
        let value = response("gpt-4.1-mini", 100, 0, 0, 20);
        for url in [
            "https://example.com/v1/",
            "https://api.openai.com.example.com/v1/",
            "https://eu.api.openai.com/v1/",
        ] {
            assert!(estimate(url, "gpt-4.1-mini", None, Some(&value))
                .usd
                .is_none());
        }
        for patch in [
            json!({"usage": null}),
            json!({"service_tier": "unknown"}),
            json!({"output": [{"type": "web_search_call"}]}),
            json!({"output": [{"type": "image_generation_call"}]}),
            json!({"usage": {"input_tokens": 100, "output_tokens": 1,
                "input_tokens_details": {"cached_tokens": 101}}}),
        ] {
            let mut invalid = value.clone();
            invalid
                .as_object_mut()
                .unwrap()
                .extend(patch.as_object().unwrap().clone());
            assert!(estimate(
                "https://api.openai.com/v1/",
                "gpt-4.1-mini",
                None,
                Some(&invalid)
            )
            .usd
            .is_none());
        }
        assert!(
            estimate("https://api.openai.com/v1/", "gpt-4.1-mini", None, None)
                .usd
                .is_none()
        );
        assert_eq!(cost(&response("gpt-4.1-mini", 0, 0, 0, 0)), 0.0);
    }
}
