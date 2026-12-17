//! Includes generated Cursor protobuf types.
pub mod agent {
    #[allow(clippy::large_enum_variant)]
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/agent.v1.rs"));
    }
}

pub mod aiserver {
    pub mod v1 {
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BidiRequestId {
            #[prost(string, tag = "1")]
            pub request_id: String,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BidiAppendRequest {
            #[prost(string, tag = "1")]
            pub data: String,
            #[prost(message, optional, tag = "2")]
            pub request_id: Option<BidiRequestId>,
            #[prost(int64, tag = "3")]
            pub append_seqno: i64,
            #[prost(bytes = "vec", tag = "4")]
            pub data_binary: Vec<u8>,
        }

        /// HTTP/1.0 compatibility mode polls one server message per request.
        /// `start_request` marks the first poll of a run; the request id is the
        /// same one used by the paired `BidiAppend` calls.
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BidiPollRequest {
            #[prost(message, optional, tag = "1")]
            pub request_id: Option<BidiRequestId>,
            #[prost(bool, optional, tag = "2")]
            pub start_request: Option<bool>,
        }

        /// `data` is the hex-encoded serialized server message; `seqno` starts
        /// at zero for one run and increases by one per delivered message.
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BidiPollResponse {
            #[prost(int64, tag = "1")]
            pub seqno: i64,
            #[prost(string, tag = "2")]
            pub data: String,
            #[prost(bool, optional, tag = "3")]
            pub eof: Option<bool>,
        }

        /// Commit message generation request. Only the fields the local
        /// generator consumes are decoded; credentials and heavyweight context
        /// fields are intentionally left to prost's unknown-field skipping.
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct WriteGitCommitMessageRequest {
            #[prost(string, repeated, tag = "1")]
            pub diffs: Vec<String>,
            #[prost(string, repeated, tag = "2")]
            pub previous_commit_messages: Vec<String>,
            #[prost(message, optional, tag = "3")]
            pub explicit_context: Option<ExplicitContext>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct ExplicitContext {
            #[prost(string, tag = "1")]
            pub context: String,
            #[prost(string, optional, tag = "2")]
            pub repo_context: Option<String>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct WriteGitCommitMessageResponse {
            #[prost(string, tag = "1")]
            pub commit_message: String,
        }

        #[derive(Clone, Copy, PartialEq, ::prost::Message)]
        pub struct BidiAppendResponse {}

        /// `NetworkService/IsConnected` reply. The Cursor extension probes this
        /// ~10s after any slow request starts; a non-OK result is treated as
        /// "network disconnected" and aborts in-flight work (e.g. commit message
        /// generation) even while the model is still streaming, so it always
        /// answers as connected.
        #[derive(Clone, Copy, PartialEq, ::prost::Message)]
        pub struct IsConnectedResponse {}

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct CustomErrorDetails {
            #[prost(string, tag = "1")]
            pub title: String,
            #[prost(string, tag = "2")]
            pub detail: String,
            #[prost(bool, optional, tag = "3")]
            pub allow_command_links_potentially_unsafe_please_only_use_for_handwritten_trusted_markdown:
                Option<bool>,
            #[prost(bool, optional, tag = "4")]
            pub is_retryable: Option<bool>,
            #[prost(bool, optional, tag = "5")]
            pub show_request_id: Option<bool>,
            #[prost(bool, optional, tag = "6")]
            pub should_show_immediate_error: Option<bool>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct ErrorDetails {
            #[prost(enumeration = "error_details::Error", tag = "1")]
            pub error: i32,
            #[prost(message, optional, tag = "2")]
            pub details: Option<CustomErrorDetails>,
            #[prost(bool, optional, tag = "3")]
            pub is_expected: Option<bool>,
        }

        pub mod error_details {
            #[derive(
                Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration,
            )]
            #[repr(i32)]
            pub enum Error {
                Unspecified = 0,
                CustomMessage = 29,
                ProviderError = 57,
                Internal = 59,
            }
        }

        // ---- Agent Review (bugbot) ----
        // Minimal field sets: prost skips unknown fields, and the local review
        // loop only reads the diff, context files and instructions.

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct StreamBugBotAgenticClientMessage {
            #[prost(
                oneof = "stream_bug_bot_agentic_client_message::Message",
                tags = "1, 2, 3"
            )]
            pub message: Option<stream_bug_bot_agentic_client_message::Message>,
        }

        pub mod stream_bug_bot_agentic_client_message {
            #[allow(clippy::large_enum_variant)]
            #[derive(Clone, PartialEq, ::prost::Oneof)]
            pub enum Message {
                #[prost(message, tag = "1")]
                Start(super::StreamBugBotRequest),
                #[prost(message, tag = "2")]
                ExecClientMessage(super::super::super::agent::v1::ExecClientMessage),
                #[prost(message, tag = "3")]
                ExecClientControlMessage(super::super::super::agent::v1::ExecClientControlMessage),
            }
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct StreamBugBotAgenticServerMessage {
            #[prost(
                oneof = "stream_bug_bot_agentic_server_message::Message",
                tags = "1, 2, 3"
            )]
            pub message: Option<stream_bug_bot_agentic_server_message::Message>,
        }

        pub mod stream_bug_bot_agentic_server_message {
            #[allow(clippy::large_enum_variant)]
            #[derive(Clone, PartialEq, ::prost::Oneof)]
            pub enum Message {
                #[prost(message, tag = "1")]
                BugbotResponse(super::StreamBugBotResponse),
                #[prost(message, tag = "2")]
                ExecServerMessage(super::super::super::agent::v1::ExecServerMessage),
                #[prost(message, tag = "3")]
                ExecServerControlMessage(super::super::super::agent::v1::ExecServerControlMessage),
            }
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct StreamBugBotRequest {
            #[prost(message, optional, tag = "1")]
            pub git_diff: Option<GitDiff>,
            #[prost(message, repeated, tag = "13")]
            pub context_files: Vec<CodeBlock>,
            #[prost(message, optional, tag = "2")]
            pub model_details: Option<ModelDetails>,
            #[prost(string, optional, tag = "3")]
            pub user_instructions: Option<String>,
            #[prost(string, optional, tag = "4")]
            pub bug_detection_guidelines: Option<String>,
            #[prost(int32, optional, tag = "5")]
            pub iterations: Option<i32>,
            #[prost(int32, optional, tag = "12")]
            pub unified_context_lines: Option<i32>,
            #[prost(bool, tag = "6")]
            pub in_background_subsidized: bool,
            #[prost(string, optional, tag = "7")]
            pub session_id: Option<String>,
            #[prost(string, optional, tag = "8")]
            pub price_id: Option<String>,
            #[prost(bool, tag = "9")]
            pub has_telemetry: bool,
            #[prost(string, optional, tag = "10")]
            pub constrain_to_file: Option<String>,
            #[prost(message, optional, tag = "11")]
            pub constrain_to_range: Option<stream_bug_bot_request::Range>,
            #[prost(bool, optional, tag = "14")]
            pub deep_review: Option<bool>,
        }

        pub mod stream_bug_bot_request {
            #[derive(Clone, Copy, PartialEq, ::prost::Message)]
            pub struct Range {
                #[prost(int32, tag = "1")]
                pub start_line: i32,
                #[prost(int32, tag = "2")]
                pub end_line_inclusive: i32,
            }
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct StreamBugBotResponse {
            #[prost(message, optional, tag = "1")]
            pub bug_reports: Option<BugReports>,
            #[prost(message, optional, tag = "2")]
            pub status: Option<BugBotStatus>,
            #[prost(string, optional, tag = "3")]
            pub summary: Option<String>,
            #[prost(message, optional, tag = "4")]
            pub trial_notification: Option<BugbotTrialNotification>,
            #[prost(int32, optional, tag = "5")]
            pub num_turns: Option<i32>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BugBotStatus {
            #[prost(enumeration = "bug_bot_status::Status", tag = "1")]
            pub status: i32,
            #[prost(string, tag = "2")]
            pub message: String,
            #[prost(int32, optional, tag = "3")]
            pub iterations_completed: Option<i32>,
            #[prost(int32, optional, tag = "4")]
            pub total_iterations: Option<i32>,
            #[prost(int32, optional, tag = "5")]
            pub total_tokens: Option<i32>,
            #[prost(int32, optional, tag = "6")]
            pub processed_tokens: Option<i32>,
            #[prost(float, optional, tag = "7")]
            pub processed_cost: Option<f32>,
            #[prost(int32, optional, tag = "8")]
            pub thinking_tokens: Option<i32>,
            #[prost(float, optional, tag = "9")]
            pub thinking_cost: Option<f32>,
        }

        pub mod bug_bot_status {
            #[derive(
                Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration,
            )]
            #[repr(i32)]
            pub enum Status {
                Unspecified = 0,
                InProgress = 1,
                InProgressIterations = 2,
                Done = 3,
                Error = 4,
            }
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BugReports {
            #[prost(message, repeated, tag = "1")]
            pub bug_reports: Vec<BugReport>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BugReport {
            #[prost(message, repeated, tag = "1")]
            pub locations: Vec<BugLocation>,
            #[prost(string, tag = "2")]
            pub id: String,
            #[prost(string, tag = "3")]
            pub description: String,
            #[prost(float, optional, tag = "4")]
            pub confidence: Option<f32>,
            #[prost(string, optional, tag = "5")]
            pub category: Option<String>,
            #[prost(string, optional, tag = "6")]
            pub severity: Option<String>,
            #[prost(string, optional, tag = "7")]
            pub title: Option<String>,
            #[prost(string, optional, tag = "9")]
            pub rationale: Option<String>,
            #[prost(string, optional, tag = "10")]
            pub triggered_by_rule_id: Option<String>,
            #[prost(float, optional, tag = "11")]
            pub model_confidence: Option<f32>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BugLocation {
            #[prost(string, tag = "1")]
            pub file: String,
            #[prost(int32, tag = "2")]
            pub start_line: i32,
            #[prost(int32, tag = "3")]
            pub end_line: i32,
            #[prost(string, repeated, tag = "4")]
            pub code_lines: Vec<String>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct BugbotTrialNotification {
            #[prost(bool, tag = "1")]
            pub show: bool,
            #[prost(string, optional, tag = "2")]
            pub message: Option<String>,
            #[prost(string, optional, tag = "3")]
            pub learn_more_url: Option<String>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct GitDiff {
            #[prost(message, repeated, tag = "1")]
            pub diffs: Vec<FileDiff>,
            #[prost(enumeration = "git_diff::DiffType", tag = "2")]
            pub diff_type: i32,
        }

        pub mod git_diff {
            #[derive(
                Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration,
            )]
            #[repr(i32)]
            pub enum DiffType {
                Unspecified = 0,
                DiffToHead = 1,
                DiffFromBranchToMain = 2,
            }
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct FileDiff {
            #[prost(message, repeated, tag = "3")]
            pub chunks: Vec<file_diff::Chunk>,
            #[prost(int32, tag = "4")]
            pub added: i32,
            #[prost(int32, tag = "5")]
            pub removed: i32,
            #[prost(string, tag = "1")]
            pub from: String,
            #[prost(string, tag = "2")]
            pub to: String,
            #[prost(string, optional, tag = "6")]
            pub before_file_contents: Option<String>,
            #[prost(string, optional, tag = "7")]
            pub after_file_contents: Option<String>,
            #[prost(bool, optional, tag = "8")]
            pub is_generated: Option<bool>,
        }

        pub mod file_diff {
            #[derive(Clone, PartialEq, ::prost::Message)]
            pub struct Chunk {
                #[prost(string, tag = "1")]
                pub content: String,
                #[prost(string, repeated, tag = "2")]
                pub lines: Vec<String>,
                #[prost(int32, tag = "3")]
                pub old_start: i32,
                #[prost(int32, tag = "4")]
                pub old_lines: i32,
                #[prost(int32, tag = "5")]
                pub new_start: i32,
                #[prost(int32, tag = "6")]
                pub new_lines: i32,
            }
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct CodeBlock {
            #[prost(string, tag = "1")]
            pub relative_workspace_path: String,
            #[prost(string, optional, tag = "2")]
            pub file_contents: Option<String>,
            #[prost(string, tag = "4")]
            pub contents: String,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct ModelDetails {
            #[prost(string, optional, tag = "1")]
            pub model_name: Option<String>,
        }

        /// POST /aiserver.v1.AiService/ClassifyAgentAutoReview (Connect unary).
        /// The Cursor official classifier and the bridge's local handler share
        /// this wire shape; only the fields the bridge reads or sends are kept.
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct ClassifyAgentAutoReviewRequest {
            #[prost(message, optional, tag = "1")]
            pub args: Option<crate::cursor::protocol::proto::agent::v1::SmartModeClassifierArgs>,
            #[prost(uint32, optional, tag = "2")]
            pub attempt_index: Option<u32>,
            #[prost(string, optional, tag = "3")]
            pub mode: Option<String>,
            #[prost(string, repeated, tag = "4")]
            pub workspace_paths: Vec<String>,
            #[prost(bool, optional, tag = "5")]
            pub caller_records_classifier_call: Option<bool>,
        }

        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct ClassifyAgentAutoReviewResponse {
            #[prost(message, optional, tag = "1")]
            pub result:
                Option<crate::cursor::protocol::proto::agent::v1::SmartModeClassifierResult>,
            #[prost(uint32, optional, tag = "2")]
            pub server_duration_ms: Option<u32>,
        }
    }
}
