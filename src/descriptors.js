const DOWNSTREAM_CANONICAL_URL = "https://sandstorm.io/llm-conversation-api/v1alpha1";

const UPSTREAM_PRESETS = {
  openai: {
    name: "OpenAI-compatible API",
    canonicalUrl: "https://api.openai.com/v1",
    descriptor:
      "EA1QAQEAABEBF1EEAQH/x80lxnnjecgAQAMRCdIAAf9odHRwczovLwJhcGkub3BlbmFpLmNvbS92ATE=",
    saveLabel: "upstream openai-compatible api"
  }
};

module.exports = {
  DOWNSTREAM_CANONICAL_URL,
  UPSTREAM_PRESETS
};
