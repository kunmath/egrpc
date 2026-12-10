// egrpc — HTTP/2 session: thin RAII wrapper over nghttp2 (design §4.2, §5.2).

#include "transport/http2_session.h"

#include <nghttp2/nghttp2.h>

#include <algorithm>
#include <climits>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <utility>

namespace egrpc {
namespace internal {

namespace {

inline bool BytesEq(const uint8_t* p, size_t n, const char* lit, size_t lit_len) {
  return n == lit_len && std::memcmp(p, lit, lit_len) == 0;
}

inline int ParseAsciiNonNegInt(const uint8_t* p, size_t n) {
  // Matches std::atoi behavior on ":status" (leading ASCII digits).
  size_t i = 0;
  while (i < n && (p[i] == ' ' || p[i] == '\t')) ++i;
  int val = 0;
  while (i < n && p[i] >= '0' && p[i] <= '9') {
    val = val * 10 + (p[i] - '0');
    ++i;
  }
  return val;
}

inline bool ParseGrpcStatusBytes(const uint8_t* p, size_t n, int* code) {
  if (n == 0 || n > 10) return false;
  int64_t val = 0;
  for (size_t i = 0; i < n; ++i) {
    if (p[i] < '0' || p[i] > '9') return false;
    val = val * 10 + (p[i] - '0');
  }
  // Out-of-range codes pass through like upstream; values > INT32_MAX collapse to UNKNOWN (2).
  *code = (val <= INT32_MAX) ? static_cast<int>(val) : 2;
  return true;
}

inline bool IsGrpcContentTypeBytes(const uint8_t* p, size_t n) {
  return n >= 16 && std::memcmp(p, "application/grpc", 16) == 0 &&
         (n == 16 || p[16] == '+' || p[16] == ';');
}

inline nghttp2_nv MakeStaticNv(const char* name, size_t namelen, const char* val, size_t vallen,
                               uint8_t flags = NGHTTP2_NV_FLAG_NO_COPY_NAME |
                                               NGHTTP2_NV_FLAG_NO_COPY_VALUE) {
  return {reinterpret_cast<uint8_t*>(const_cast<char*>(name)),
          reinterpret_cast<uint8_t*>(const_cast<char*>(val)), namelen, vallen, flags};
}

}  // namespace

// nghttp2 callbacks. Declared as a friend of Http2Session in the header so the
// static trampolines can reach the private state directly.
struct Http2Session::Impl {
  static Stream* FindStream(nghttp2_session* session, int32_t stream_id) {
    return static_cast<Stream*>(nghttp2_session_get_stream_user_data(session, stream_id));
  }

  static int OnFrameRecv(nghttp2_session* session, const nghttp2_frame* frame, void* user_data) {
    auto* self = static_cast<Http2Session*>(user_data);
    switch (frame->hd.type) {
      case NGHTTP2_DATA: {
        Stream* stream = FindStream(session, frame->hd.stream_id);
        if (stream == nullptr) break;
        // Even with no_auto_window_update=1, nghttp2 accounts for DATA padding
        // internally, but only flushes WINDOW_UPDATE once its threshold is
        // crossed. Re-check FlushManualStreamCredit so padding on a tight
        // window can never deadlock the first legal max-size message.
        if (frame->data.padlen > 0 && stream->manual_flow_control) {
          self->FlushManualStreamCredit(stream, frame->hd.stream_id);
        }
        if ((frame->hd.flags & NGHTTP2_FLAG_END_STREAM) != 0) {
          if (stream->delegate != nullptr) {
            stream->delegate->OnStreamResponseEndStream(stream->user_ctx);
          } else if (stream->hooks.on_response_end_stream) {
            stream->hooks.on_response_end_stream();
          }
        }
        break;
      }
      case NGHTTP2_HEADERS: {
        Stream* stream = FindStream(session, frame->hd.stream_id);
        if (stream == nullptr) break;
        const bool end_stream = (frame->hd.flags & NGHTTP2_FLAG_END_STREAM) != 0;
        if (stream->delegate != nullptr) {
          ParsedHeaders parsed = std::move(stream->parsed);
          stream->parsed = ParsedHeaders{};
          stream->pending_header_bytes = 0;
          if (stream->header_overflow) {
            stream->header_overflow = false;
            stream->delegate->OnStreamMetadataTooLarge(stream->user_ctx);
            break;
          }
          if (frame->headers.cat == NGHTTP2_HCAT_RESPONSE ||
              (!stream->final_response_headers_seen &&
               frame->headers.cat == NGHTTP2_HCAT_HEADERS)) {
            if (parsed.http_status >= 100 && parsed.http_status < 200 && !end_stream) {
              break;
            }
            stream->final_response_headers_seen = true;
            stream->delegate->OnStreamResponseHeaders(stream->user_ctx, std::move(parsed),
                                                      end_stream);
          } else {
            stream->delegate->OnStreamTrailers(stream->user_ctx, std::move(parsed));
          }
          if (end_stream && stream->delegate != nullptr) {
            stream->delegate->OnStreamResponseEndStream(stream->user_ctx);
          }
          break;
        }

        HeaderList headers = std::move(stream->pending_headers);
        stream->pending_headers.clear();
        stream->pending_header_bytes = 0;
        if (stream->header_overflow) {
          stream->header_overflow = false;
          if (stream->hooks.on_metadata_too_large) stream->hooks.on_metadata_too_large();
          break;
        }
        // Informational 1xx responses arrive as HCAT_RESPONSE; nghttp2 then
        // delivers the final response (e.g. 200) as HCAT_HEADERS. Ignore 1xx
        // blocks and route the first non-1xx block to on_response_headers.
        if (frame->headers.cat == NGHTTP2_HCAT_RESPONSE ||
            (!stream->final_response_headers_seen && frame->headers.cat == NGHTTP2_HCAT_HEADERS)) {
          int status = 0;
          for (const auto& h : headers) {
            if (h.first == ":status") {
              status = std::atoi(h.second.c_str());
              break;
            }
          }
          if (status >= 100 && status < 200 && !end_stream) {
            break;
          }
          stream->final_response_headers_seen = true;
          if (stream->hooks.on_response_headers) {
            stream->hooks.on_response_headers(std::move(headers), end_stream);
          }
        } else if (stream->hooks.on_trailers) {
          stream->hooks.on_trailers(std::move(headers));
        }
        if (end_stream && stream->hooks.on_response_end_stream) {
          stream->hooks.on_response_end_stream();
        }
        break;
      }
      case NGHTTP2_RST_STREAM: {
        Stream* stream = FindStream(session, frame->hd.stream_id);
        if (stream != nullptr) {
          if (stream->delegate != nullptr) {
            stream->delegate->OnStreamPeerReset(stream->user_ctx, frame->rst_stream.error_code);
          } else if (stream->hooks.on_peer_reset) {
            stream->hooks.on_peer_reset(frame->rst_stream.error_code);
          }
        }
        break;
      }
      case NGHTTP2_SETTINGS:
        if (frame->hd.flags & NGHTTP2_FLAG_ACK) {
          if (self->hooks_.on_settings_ack) self->hooks_.on_settings_ack();
        } else {
          self->remote_settings_received_ = true;
          if (self->hooks_.on_remote_settings) self->hooks_.on_remote_settings();
        }
        break;
      case NGHTTP2_PING:
        if (frame->hd.flags & NGHTTP2_FLAG_ACK) {
          self->ping_outstanding_ = false;
          ++self->pings_acked_;
          if (self->hooks_.on_ping_ack) self->hooks_.on_ping_ack();
        }
        break;
      case NGHTTP2_GOAWAY: {
        self->draining_ = true;
        const nghttp2_goaway& goaway = frame->goaway;
        static const char kTooManyPings[] = "too_many_pings";
        const size_t kTooManyPingsLen = sizeof(kTooManyPings) - 1;
        self->too_many_pings_ =
            goaway.error_code == NGHTTP2_ENHANCE_YOUR_CALM && goaway.opaque_data != nullptr &&
            goaway.opaque_data_len == kTooManyPingsLen &&
            std::memcmp(goaway.opaque_data, kTooManyPings, kTooManyPingsLen) == 0;
        if (self->hooks_.on_goaway) {
          self->hooks_.on_goaway(goaway.error_code, goaway.last_stream_id, self->too_many_pings_);
        }
        break;
      }
      default:
        break;
    }
    return 0;
  }

  static int OnHeader(nghttp2_session* session, const nghttp2_frame* frame, const uint8_t* name,
                      size_t namelen, const uint8_t* value, size_t valuelen, uint8_t /*flags*/,
                      void* user_data) {
    auto* self = static_cast<Http2Session*>(user_data);
    if (frame->hd.type != NGHTTP2_HEADERS) return 0;
    Stream* stream = FindStream(session, frame->hd.stream_id);
    if (stream == nullptr || stream->header_overflow) return 0;
    stream->pending_header_bytes += namelen + valuelen + 32;
    if (stream->pending_header_bytes > self->options_.max_header_list_size) {
      // Keep decoding (HPACK state must stay in sync) but retain nothing more.
      stream->header_overflow = true;
      stream->pending_headers.clear();
      stream->pending_headers.shrink_to_fit();
      stream->parsed = ParsedHeaders{};
      return 0;
    }
    if (stream->delegate != nullptr) {
      const bool end_stream = (frame->hd.flags & NGHTTP2_FLAG_END_STREAM) != 0;
      const bool is_response =
          (frame->headers.cat == NGHTTP2_HCAT_RESPONSE ||
           (!stream->final_response_headers_seen && frame->headers.cat == NGHTTP2_HCAT_HEADERS));
      const bool is_trailers_or_end = !is_response || end_stream;
      if (namelen > 0 && name[0] == ':') {
        if (is_response && BytesEq(name, namelen, ":status", 7)) {
          stream->parsed.http_status = ParseAsciiNonNegInt(value, valuelen);
        }
        return 0;
      }
      if (is_response && BytesEq(name, namelen, "content-type", 12)) {
        stream->parsed.has_content_type = true;
        stream->parsed.content_type_is_grpc = IsGrpcContentTypeBytes(value, valuelen);
        if (!stream->parsed.content_type_is_grpc) {
          stream->parsed.content_type_raw.assign(reinterpret_cast<const char*>(value), valuelen);
        } else {
          stream->parsed.content_type_raw.clear();
        }
        return 0;
      }
      if (is_trailers_or_end && BytesEq(name, namelen, "grpc-status", 11)) {
        stream->parsed.has_grpc_status = true;
        int code = 0;
        stream->parsed.grpc_status_valid = ParseGrpcStatusBytes(value, valuelen, &code);
        stream->parsed.grpc_status_code = code;
        if (!stream->parsed.grpc_status_valid) {
          stream->parsed.grpc_status_raw.assign(reinterpret_cast<const char*>(value), valuelen);
        } else {
          stream->parsed.grpc_status_raw.clear();
        }
        return 0;
      }
      if (is_trailers_or_end && BytesEq(name, namelen, "grpc-message", 12)) {
        if (valuelen > 0) {
          stream->parsed.grpc_message_raw.assign(reinterpret_cast<const char*>(value), valuelen);
        } else {
          stream->parsed.grpc_message_raw.clear();
        }
        return 0;
      }
      stream->parsed.metadata.emplace_back(
          std::string(reinterpret_cast<const char*>(name), namelen),
          std::string(reinterpret_cast<const char*>(value), valuelen));
      return 0;
    }

    stream->pending_headers.emplace_back(
        std::string(reinterpret_cast<const char*>(name), namelen),
        std::string(reinterpret_cast<const char*>(value), valuelen));
    return 0;
  }

  static int OnDataChunkRecv(nghttp2_session* session, uint8_t /*flags*/, int32_t stream_id,
                             const uint8_t* data, size_t len, void* user_data) {
    auto* self = static_cast<Http2Session*>(user_data);
    // Connection-level credit is always returned immediately (§5.4) so a
    // slow/stalled stream never starves sibling streams or leaks window on a
    // recently-reset stream.
    if (len > 0) {
      nghttp2_session_consume_connection(session, len);
    }
    Stream* stream = FindStream(session, stream_id);
    if (stream == nullptr) return 0;
    if (!stream->manual_flow_control && len > 0) {
      nghttp2_session_consume_stream(session, stream_id, len);
    } else if (stream->manual_flow_control) {
      stream->unconsumed_payload_bytes += len;
    }
    if (stream->delegate != nullptr) {
      stream->delegate->OnStreamData(stream->user_ctx, data, len);
    } else if (stream->hooks.on_data) {
      stream->hooks.on_data(data, len);
    }
    // For manual-flow streams, if prior Read()s or padding already freed
    // credit and this chunk pushed remaining peer window to half or less,
    // flush all eligible credit so a following max-size message cannot stall.
    if (stream->manual_flow_control) {
      self->FlushManualStreamCredit(stream, stream_id);
    }
    return 0;
  }

  static int OnStreamClose(nghttp2_session* session, int32_t stream_id, uint32_t error_code,
                           void* user_data) {
    auto* self = static_cast<Http2Session*>(user_data);
    Stream* raw = FindStream(session, stream_id);
    if (raw == nullptr) return 0;
    nghttp2_session_set_stream_user_data(session, stream_id, nullptr);
    self->UnlinkStream(raw);
    const std::unique_ptr<Stream> stream(raw);
    --self->active_streams_;
    if (stream->delegate != nullptr) {
      stream->delegate->OnStreamClose(stream->user_ctx, error_code);
    } else if (stream->hooks.on_close) {
      stream->hooks.on_close(error_code);
    }
    return 0;
  }

  // Data provider for SubmitRequest: uses NGHTTP2_DATA_FLAG_NO_COPY for
  // non-empty chunks so payload bytes go straight into out_ in SendDataCallback
  // without an extra copy through nghttp2's internal frame buffer.
  static ssize_t DataSourceRead(nghttp2_session* /*session*/, int32_t /*stream_id*/,
                                uint8_t* /*buf*/, size_t length, uint32_t* data_flags,
                                nghttp2_data_source* source, void* /*user_data*/) {
    auto* stream = static_cast<Stream*>(source->ptr);
    const size_t remaining = stream->body.size() - stream->body_offset;
    const size_t n = std::min(length, remaining);
    if (stream->body_offset + n == stream->body.size()) *data_flags |= NGHTTP2_DATA_FLAG_EOF;
    if (n > 0) *data_flags |= NGHTTP2_DATA_FLAG_NO_COPY;
    return static_cast<ssize_t>(n);
  }

  static constexpr size_t kMaxRefillBytes = 64 * 1024;

  // Non-DATA frames (preface, SETTINGS, HEADERS, PING, WINDOW_UPDATE, ...).
  static ssize_t SendCallback(nghttp2_session* /*session*/, const uint8_t* data, size_t length,
                              int /*flags*/, void* user_data) {
    auto* self = static_cast<Http2Session*>(user_data);
    if (!self->out_.empty() && self->out_.size() >= kMaxRefillBytes) {
      return NGHTTP2_ERR_WOULDBLOCK;
    }
    self->out_.insert(self->out_.end(), data, data + length);
    return static_cast<ssize_t>(length);
  }

  // Zero-copy DATA frames: appends the 9-byte frame header and payload slice
  // directly from stream->body into out_, avoiding nghttp2's frame buffer copy.
  static int SendDataCallback(nghttp2_session* /*session*/, nghttp2_frame* frame,
                              const uint8_t* framehd, size_t length, nghttp2_data_source* source,
                              void* user_data) {
    auto* self = static_cast<Http2Session*>(user_data);
    const size_t padlen = frame->data.padlen;
    const size_t total = 9 + padlen + length;
    if (!self->out_.empty() && self->out_.size() + total > kMaxRefillBytes) {
      return NGHTTP2_ERR_WOULDBLOCK;
    }
    auto* stream = static_cast<Stream*>(source->ptr);
    const size_t base = self->out_.size();
    self->out_.resize(base + total);
    uint8_t* dst = self->out_.data() + base;
    std::memcpy(dst, framehd, 9);
    dst += 9;
    if (padlen > 0) {
      *dst++ = static_cast<uint8_t>(padlen - 1);
    }
    if (length > 0) {
      std::memcpy(dst, stream->body.data() + stream->body_offset, length);
      dst += length;
      stream->body_offset += length;
    }
    if (padlen > 1) {
      std::memset(dst, 0, padlen - 1);
    }
    return 0;
  }
};

Http2Session::Http2Session(const Http2SessionOptions& options, Hooks hooks, TimePoint now)
    : options_(options), hooks_(std::move(hooks)), last_read_(now) {
  nghttp2_session_callbacks* callbacks = nullptr;
  if (nghttp2_session_callbacks_new(&callbacks) != 0) {
    error_ = "nghttp2_session_callbacks_new failed";
    return;
  }
  nghttp2_session_callbacks_set_on_frame_recv_callback(callbacks, &Impl::OnFrameRecv);
  nghttp2_session_callbacks_set_on_header_callback(callbacks, &Impl::OnHeader);
  nghttp2_session_callbacks_set_on_data_chunk_recv_callback(callbacks, &Impl::OnDataChunkRecv);
  nghttp2_session_callbacks_set_on_stream_close_callback(callbacks, &Impl::OnStreamClose);
  nghttp2_session_callbacks_set_send_callback(callbacks, &Impl::SendCallback);
  nghttp2_session_callbacks_set_send_data_callback(callbacks, &Impl::SendDataCallback);

  out_.reserve(Impl::kMaxRefillBytes);

  // Disable automatic WINDOW_UPDATE globally (§5.4): connection credit and
  // unary stream credit are returned explicitly on DATA receipt, while
  // server-streaming streams return stream credit only via ConsumeStream().
  nghttp2_option* ng_opt = nullptr;
  if (nghttp2_option_new(&ng_opt) != 0) {
    nghttp2_session_callbacks_del(callbacks);
    error_ = "nghttp2_option_new failed";
    return;
  }
  nghttp2_option_set_no_auto_window_update(ng_opt, 1);

  const int new_rc = nghttp2_session_client_new2(&session_, callbacks, this, ng_opt);
  nghttp2_option_del(ng_opt);
  nghttp2_session_callbacks_del(callbacks);
  if (new_rc != 0) {
    error_ = std::string("nghttp2_session_client_new2 failed: ") + nghttp2_strerror(new_rc);
    session_ = nullptr;
    return;
  }

  // Advertise our SETTINGS. nghttp2 has already queued the connection preface.
  const nghttp2_settings_entry iv[] = {
      {NGHTTP2_SETTINGS_MAX_CONCURRENT_STREAMS, options_.max_concurrent_streams},
      {NGHTTP2_SETTINGS_INITIAL_WINDOW_SIZE, options_.initial_window_size},
      {NGHTTP2_SETTINGS_ENABLE_PUSH, 0},
      {NGHTTP2_SETTINGS_MAX_HEADER_LIST_SIZE, options_.max_header_list_size},
  };
  const int settings_rc =
      nghttp2_submit_settings(session_, NGHTTP2_FLAG_NONE, iv, sizeof(iv) / sizeof(iv[0]));
  if (settings_rc != 0) {
    error_ = std::string("nghttp2_submit_settings failed: ") + nghttp2_strerror(settings_rc);
    nghttp2_session_del(session_);
    session_ = nullptr;
    return;
  }

  // Raise the connection-level (stream 0) receive window to at least
  // initial_window_size (and at least the RFC 7540 65535 initial window so
  // small test stream windows never under-size the connection window).
  // SETTINGS_INITIAL_WINDOW_SIZE caps at 2^31-1; clamp so a user-supplied
  // value cannot go negative through the cast.
  const int32_t stream_window = static_cast<int32_t>(
      std::min<uint32_t>(options_.initial_window_size, static_cast<uint32_t>(INT32_MAX)));
  const int32_t conn_window = std::max<int32_t>(stream_window, 65535);
  const int window_rc =
      nghttp2_session_set_local_window_size(session_, NGHTTP2_FLAG_NONE, 0, conn_window);
  if (window_rc != 0) {
    error_ =
        std::string("nghttp2_session_set_local_window_size failed: ") + nghttp2_strerror(window_rc);
    nghttp2_session_del(session_);
    session_ = nullptr;
    return;
  }
}

Http2Session::~Http2Session() {
  nghttp2_session_del(session_);
  session_ = nullptr;
  while (streams_head_ != nullptr) {
    Stream* next = streams_head_->next;
    delete streams_head_;
    streams_head_ = next;
  }
}

void Http2Session::LinkStream(Stream* s) {
  s->prev = nullptr;
  s->next = streams_head_;
  if (streams_head_ != nullptr) streams_head_->prev = s;
  streams_head_ = s;
}

void Http2Session::UnlinkStream(Stream* s) {
  if (s->prev != nullptr) {
    s->prev->next = s->next;
  } else {
    streams_head_ = s->next;
  }
  if (s->next != nullptr) s->next->prev = s->prev;
  s->prev = nullptr;
  s->next = nullptr;
}

Http2Session::Stream* Http2Session::FindStreamById(int32_t stream_id) const {
  if (session_ == nullptr || stream_id <= 0) return nullptr;
  if (Stream* s = Impl::FindStream(session_, stream_id)) return s;
  // Streams queued by nghttp2_submit_request() are not installed in nghttp2's
  // stream map until nghttp2_session_send() opens them; check our live list.
  for (Stream* s = streams_head_; s != nullptr; s = s->next) {
    if (s->stream_id == stream_id) return s;
  }
  return nullptr;
}

bool Http2Session::ok() const { return session_ != nullptr; }

bool Http2Session::ReceiveBytes(TimePoint now, const uint8_t* data, size_t len) {
  if (session_ == nullptr) return false;
  // A read is a read even if it turns out malformed — keepalive liveness is
  // measured at the transport level, so bump the clock before feeding nghttp2.
  // Any read also satisfies an outstanding keepalive PING.
  if (len > 0) {
    last_read_ = now;
    ping_outstanding_ = false;
  }
  const ssize_t rc = nghttp2_session_mem_recv(session_, data, len);
  if (rc < 0) {
    error_ = std::string("nghttp2 receive error: ") + nghttp2_strerror(static_cast<int>(rc));
    return false;
  }
  return true;
}

int32_t Http2Session::SubmitUnaryRequest(const HeaderList& headers, std::string body,
                                         StreamHooks hooks) {
  return SubmitRequest(headers, std::move(body), std::move(hooks),
                       /*manual_flow_control=*/false);
}

int32_t Http2Session::SubmitServerStreamRequest(const HeaderList& headers, std::string body,
                                                StreamHooks hooks) {
  return SubmitRequest(headers, std::move(body), std::move(hooks),
                       /*manual_flow_control=*/true);
}

int32_t Http2Session::SubmitRequest(const HeaderList& headers, std::string body, StreamHooks hooks,
                                    bool manual_flow_control) {
  call_error_.clear();
  if (session_ == nullptr) {
    call_error_ = "session not initialized";
    return -1;
  }
  if (draining_) {
    call_error_ = "session is draining (GOAWAY received); no new streams";
    return -1;
  }

  auto stream = std::make_unique<Stream>();
  stream->hooks = std::move(hooks);
  stream->body = std::move(body);
  stream->manual_flow_control = manual_flow_control;

  // nghttp2_nv wants non-const pointers but copies names and values during
  // submit (no NO_COPY flags set), so the casts do not outlive this call.
  nghttp2_nv nva_stack[16];
  std::vector<nghttp2_nv> nva_heap;
  nghttp2_nv* nva = nva_stack;
  if (headers.size() > 16) {
    nva_heap.resize(headers.size());
    nva = nva_heap.data();
  }
  for (size_t i = 0; i < headers.size(); ++i) {
    const Header& h = headers[i];
    nva[i] = {reinterpret_cast<uint8_t*>(const_cast<char*>(h.first.data())),
              reinterpret_cast<uint8_t*>(const_cast<char*>(h.second.data())), h.first.size(),
              h.second.size(), NGHTTP2_NV_FLAG_NONE};
  }

  nghttp2_data_provider provider{};
  provider.source.ptr = stream.get();
  provider.read_callback = &Impl::DataSourceRead;

  const int32_t stream_id =
      nghttp2_submit_request(session_, nullptr, nva, headers.size(), &provider, stream.get());
  if (stream_id < 0) {
    call_error_ = std::string("nghttp2_submit_request failed: ") + nghttp2_strerror(stream_id);
    return -1;
  }
  stream->stream_id = stream_id;
  LinkStream(stream.release());
  ++active_streams_;
  return stream_id;
}

int32_t Http2Session::SubmitGrpcRequest(const GrpcRequestHeaders& headers, std::string body,
                                        bool manual_flow_control, StreamDelegate* delegate,
                                        void* user_ctx) {
  call_error_.clear();
  if (session_ == nullptr) {
    call_error_ = "session not initialized";
    return -1;
  }
  if (draining_) {
    call_error_ = "session is draining (GOAWAY received); no new streams";
    return -1;
  }

  auto stream = std::make_unique<Stream>();
  stream->delegate = delegate;
  stream->user_ctx = user_ctx;
  stream->body = std::move(body);
  stream->manual_flow_control = manual_flow_control;

  const size_t extra_n = headers.extra_metadata != nullptr ? headers.extra_metadata->size() : 0;
  const size_t total_n = 8 + (headers.timeout_len > 0 ? 1 : 0) + extra_n;
  nghttp2_nv nva_stack[16];
  std::vector<nghttp2_nv> nva_heap;
  nghttp2_nv* nva = nva_stack;
  if (total_n > 16) {
    nva_heap.resize(total_n);
    nva = nva_heap.data();
  }

  size_t idx = 0;
  nva[idx++] = MakeStaticNv(":method", 7, "POST", 4);
  nva[idx++] = MakeStaticNv(":scheme", 7, "https", 5);
  nva[idx++] = MakeStaticNv(":path", 5, headers.method_path->data(), headers.method_path->size(),
                            NGHTTP2_NV_FLAG_NO_COPY_NAME);
  nva[idx++] = MakeStaticNv(
      ":authority", 10, headers.authority->data(), headers.authority->size(),
      static_cast<uint8_t>(
          NGHTTP2_NV_FLAG_NO_COPY_NAME |
          (headers.authority_is_channel_lifetime ? NGHTTP2_NV_FLAG_NO_COPY_VALUE : 0)));
  nva[idx++] = MakeStaticNv("te", 2, "trailers", 8);
  nva[idx++] = MakeStaticNv("content-type", 12, "application/grpc", 16);
  nva[idx++] =
      MakeStaticNv("user-agent", 10, headers.user_agent->data(), headers.user_agent->size());
  nva[idx++] = MakeStaticNv("grpc-accept-encoding", 20, "identity", 8);
  if (headers.timeout_len > 0) {
    nva[idx++] = MakeStaticNv("grpc-timeout", 12, headers.timeout_data, headers.timeout_len,
                              NGHTTP2_NV_FLAG_NO_COPY_NAME);
  }
  if (headers.extra_metadata != nullptr) {
    for (const Header& h : *headers.extra_metadata) {
      nva[idx++] = {reinterpret_cast<uint8_t*>(const_cast<char*>(h.first.data())),
                    reinterpret_cast<uint8_t*>(const_cast<char*>(h.second.data())), h.first.size(),
                    h.second.size(), NGHTTP2_NV_FLAG_NONE};
    }
  }

  nghttp2_data_provider provider{};
  provider.source.ptr = stream.get();
  provider.read_callback = &Impl::DataSourceRead;

  const int32_t stream_id =
      nghttp2_submit_request(session_, nullptr, nva, idx, &provider, stream.get());
  if (stream_id < 0) {
    call_error_ = std::string("nghttp2_submit_request failed: ") + nghttp2_strerror(stream_id);
    return -1;
  }
  stream->stream_id = stream_id;
  LinkStream(stream.release());
  ++active_streams_;
  return stream_id;
}

void Http2Session::DetachStream(int32_t stream_id) {
  Stream* stream = FindStreamById(stream_id);
  if (stream != nullptr) {
    stream->delegate = nullptr;
    stream->user_ctx = nullptr;
    stream->hooks = {};
  }
}

void Http2Session::ConsumeStream(int32_t stream_id, size_t bytes) {
  if (session_ == nullptr || bytes == 0) return;
  Stream* stream = FindStreamById(stream_id);
  if (stream == nullptr || !stream->manual_flow_control) return;
  stream->unconsumed_payload_bytes -= std::min(bytes, stream->unconsumed_payload_bytes);
  FlushManualStreamCredit(stream, stream_id);
}

void Http2Session::FlushManualStreamCredit(Stream* stream, int32_t stream_id) {
  if (session_ == nullptr || !stream->manual_flow_control) return;
  const int32_t effective_local =
      nghttp2_session_get_stream_effective_local_window_size(session_, stream_id);
  const int32_t recv_len =
      nghttp2_session_get_stream_effective_recv_data_length(session_, stream_id);
  const int32_t remaining = nghttp2_session_get_stream_local_window_size(session_, stream_id);
  if (effective_local <= 0 || recv_len <= 0 || remaining < 0) return;

  const int32_t half_window = std::max<int32_t>(1, effective_local / 2);

  // If the peer's remaining window is at or below half, pull any unreported
  // consumed bytes accumulated by caller Read()s before computing credit so
  // small watermarked reads never strand credit needed by a max-size message.
  if (remaining <= half_window) {
    size_t pulled = 0;
    if (stream->delegate != nullptr) {
      pulled = stream->delegate->OnStreamPullCredit(stream->user_ctx,
                                                    /*mark_wakeup_if_zero=*/true);
    } else if (stream->hooks.on_pull_credit) {
      pulled = stream->hooks.on_pull_credit(/*mark_wakeup_if_zero=*/true);
    }
    if (pulled > 0) {
      stream->unconsumed_payload_bytes -= std::min(pulled, stream->unconsumed_payload_bytes);
    }
  }

  // recv_len is nghttp2's exact count of unacknowledged flow-controlled bytes
  // on the stream (held payload + popped payload + unacked padding).
  // Subtracting unconsumed_payload_bytes yields the exact credit eligible to
  // return (popped payload + padding) with zero drift, leak, or double-credit,
  // even when nghttp2 auto-flushes padding on its own.
  if (static_cast<size_t>(recv_len) <= stream->unconsumed_payload_bytes) {
    if (remaining <= half_window) {
      if (stream->delegate != nullptr) {
        stream->delegate->OnStreamMarkCreditWanted(stream->user_ctx);
      } else if (stream->hooks.on_mark_credit_wanted) {
        stream->hooks.on_mark_credit_wanted();
      }
    }
    return;
  }
  const size_t available_credit = static_cast<size_t>(recv_len) - stream->unconsumed_payload_bytes;

  // Batch small reads/padding up to half the stream window, but flush
  // immediately whenever remaining peer window is at or below half so neither
  // small consumed messages nor padding can strand credit needed by a legal
  // max-size message.
  if (available_credit < static_cast<size_t>(half_window) && remaining > half_window) {
    return;
  }

  const int32_t to_send =
      static_cast<int32_t>(std::min<size_t>(available_credit, static_cast<size_t>(INT32_MAX)));
  if (to_send > 0) {
    nghttp2_submit_window_update(session_, NGHTTP2_FLAG_NONE, stream_id, to_send);
  }
  if (remaining <= half_window &&
      static_cast<int64_t>(remaining) + static_cast<int64_t>(to_send) <= half_window) {
    if (stream->delegate != nullptr) {
      stream->delegate->OnStreamMarkCreditWanted(stream->user_ctx);
    } else if (stream->hooks.on_mark_credit_wanted) {
      stream->hooks.on_mark_credit_wanted();
    }
  }
}

bool Http2Session::ResetStream(int32_t stream_id, uint32_t error_code) {
  call_error_.clear();
  if (session_ == nullptr || stream_id <= 0) return false;
  if (FindStreamById(stream_id) == nullptr) return true;
  const int rc = nghttp2_submit_rst_stream(session_, NGHTTP2_FLAG_NONE, stream_id, error_code);
  if (rc != 0) {
    call_error_ = std::string("nghttp2_submit_rst_stream failed: ") + nghttp2_strerror(rc);
    return false;
  }
  return true;
}

uint32_t Http2Session::remote_max_concurrent_streams() const {
  if (session_ == nullptr) return 0;
  return nghttp2_session_get_remote_settings(const_cast<nghttp2_session*>(session_),
                                             NGHTTP2_SETTINGS_MAX_CONCURRENT_STREAMS);
}

const uint8_t* Http2Session::PendingOutput(size_t* len) {
  if (session_ == nullptr) {
    *len = 0;
    return nullptr;
  }
  // Refill only once the previously produced region has been fully consumed
  // (an SSL_write_ex retry must see the same buffer). SendCallback /
  // SendDataCallback cap each refill at kMaxRefillBytes so a large peer
  // flow-control window cannot make one call copy megabytes.
  if (out_consumed_ >= out_.size()) {
    out_.clear();
    out_consumed_ = 0;
    const int rc = nghttp2_session_send(session_);
    if (rc < 0) {
      error_ = std::string("nghttp2 send error: ") + nghttp2_strerror(rc);
      *len = 0;
      return nullptr;
    }
  }
  if (out_consumed_ >= out_.size()) {
    *len = 0;
    return nullptr;
  }
  *len = out_.size() - out_consumed_;
  return out_.data() + out_consumed_;
}

void Http2Session::ConsumeOutput(size_t n) {
  out_consumed_ += n;
  if (out_consumed_ > out_.size()) out_consumed_ = out_.size();  // defensive clamp
}

bool Http2Session::WantWrite() {
  if (out_consumed_ < out_.size()) return true;
  return session_ != nullptr && nghttp2_session_want_write(session_) != 0;
}

bool Http2Session::WantRead() const {
  return session_ != nullptr &&
         nghttp2_session_want_read(const_cast<nghttp2_session*>(session_)) != 0;
}

bool Http2Session::IsStreamLocalOpen(int32_t stream_id) const {
  if (session_ == nullptr || stream_id <= 0) return false;
  return nghttp2_session_get_stream_local_close(const_cast<nghttp2_session*>(session_),
                                                stream_id) == 0;
}

void Http2Session::OnCallsStarting(TimePoint now) {
  if (active_streams_ == 0 && !options_.keepalive_permit_without_calls && !ping_outstanding_) {
    last_read_ = std::max(last_read_, now);
  }
}

std::optional<Http2Session::TimePoint> Http2Session::NextKeepaliveDeadline(
    TimePoint /*now*/) const {
  if (session_ == nullptr) return std::nullopt;
  // A PING already in flight keeps its watchdog even if the last stream
  // just ended (upstream behavior): a peer that died mid-call is detected
  // while idle rather than by the next call.
  if (ping_outstanding_) return ping_sent_ + options_.keepalive_timeout;
  if (!options_.keepalive_permit_without_calls && active_streams_ == 0) return std::nullopt;
  return last_read_ + options_.keepalive_time;
}

Http2Session::KeepaliveAction Http2Session::CheckKeepalive(TimePoint now) {
  if (session_ == nullptr) return KeepaliveAction::kNone;

  // (a) Any read since the outstanding PING was sent counts as liveness.
  if (ping_outstanding_ && last_read_ >= ping_sent_) {
    ping_outstanding_ = false;
  }

  // (b) A PING still outstanding: dead if keepalive_timeout has elapsed.
  if (ping_outstanding_) {
    if (now - ping_sent_ >= options_.keepalive_timeout) return KeepaliveAction::kDead;
    return KeepaliveAction::kNone;
  }

  // (c) No PING outstanding: keepalive is gated off without active streams
  // unless permit_without_calls is set.
  if (!options_.keepalive_permit_without_calls && active_streams_ == 0) {
    return KeepaliveAction::kNone;
  }
  if (now - last_read_ >= options_.keepalive_time) {
    const uint64_t counter = ++ping_counter_;
    uint8_t opaque[8];
    for (int i = 0; i < 8; ++i) {
      opaque[i] = static_cast<uint8_t>((counter >> (56 - 8 * i)) & 0xFFu);
    }
    const int rc = nghttp2_submit_ping(session_, NGHTTP2_FLAG_NONE, opaque);
    if (rc != 0) {
      // PING never queued: do not arm the death clock on it (a false kDead
      // would blame the peer for a local failure). Surface via error().
      error_ = std::string("nghttp2_submit_ping failed: ") + nghttp2_strerror(rc);
      return KeepaliveAction::kNone;
    }
    ping_sent_ = now;
    ping_outstanding_ = true;
    return KeepaliveAction::kPingSent;
  }
  return KeepaliveAction::kNone;
}

void Http2Session::Terminate() {
  if (session_ == nullptr) return;
  nghttp2_session_terminate_session(session_, NGHTTP2_NO_ERROR);
  draining_ = true;
}

bool Http2Session::draining() const { return draining_; }
bool Http2Session::goaway_too_many_pings() const { return too_many_pings_; }
const std::string& Http2Session::error() const { return error_; }
bool Http2Session::ping_outstanding() const { return ping_outstanding_; }
uint64_t Http2Session::pings_acked() const { return pings_acked_; }

}  // namespace internal
}  // namespace egrpc
