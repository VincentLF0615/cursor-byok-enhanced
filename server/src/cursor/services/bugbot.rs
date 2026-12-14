//! Agent Review (bugbot) takeover: configuration and routing helpers.
//!
//! Official mode keeps the current behaviour: bugbot traffic is forwarded to
//! the Cursor upstream. Magpie mode lets the engine serve the review session
//! locally with a Magpie model; the session plumbing lands in a later step,
//! so until then `local()` only steers routing and the upstream fallback in
//! `bidi_handler` still keeps official sessions working.
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AgentReviewMode {
    #[default]
    Official,
    Magpie,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct AgentReviewConfig {
    #[serde(default)]
    pub mode: AgentReviewMode,
    #[serde(default)]
    pub model: String,
}

impl AgentReviewConfig {
    /// Whether Agent Review should be served by this engine. A Magpie mode
    /// without a model name is treated as official: an empty model would
    /// produce a review that can never run.
    pub fn local(&self) -> bool {
        self.mode == AgentReviewMode::Magpie && !self.model.trim().is_empty()
    }
}

/// Paths that carry the bugbot session. The SSE and poll variants are what the
/// client uses with HTTP/2 disabled; the bidi variant appears when HTTP/2 is
/// available.
pub fn is_bugbot_path(path: &str) -> bool {
    matches!(
        path,
        "/aiserver.v1.AiService/StreamBugBot"
            | "/aiserver.v1.AiService/StreamBugBotAgentic"
            | "/aiserver.v1.AiService/StreamBugBotAgenticSSE"
            | "/aiserver.v1.AiService/StreamBugBotAgenticPoll"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn magpie_mode_requires_a_model() {
        let mut config = AgentReviewConfig {
            mode: AgentReviewMode::Magpie,
            model: String::new(),
        };
        assert!(!config.local());
        config.model = "group/opus".into();
        assert!(config.local());
    }

    #[test]
    fn official_mode_never_routes_locally() {
        let config = AgentReviewConfig {
            mode: AgentReviewMode::Official,
            model: "group/opus".into(),
        };
        assert!(!config.local());
    }

    #[test]
    fn bugbot_paths_are_recognized() {
        for path in [
            "/aiserver.v1.AiService/StreamBugBot",
            "/aiserver.v1.AiService/StreamBugBotAgentic",
            "/aiserver.v1.AiService/StreamBugBotAgenticSSE",
            "/aiserver.v1.AiService/StreamBugBotAgenticPoll",
        ] {
            assert!(is_bugbot_path(path), "{path}");
        }
        assert!(!is_bugbot_path(
            "/aiserver.v1.AiService/StreamDiffReview"
        ));
    }
}
