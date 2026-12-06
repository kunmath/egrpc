// egrpc grpcpp shim — CallCredentials implementations and composite factories.
// All metadata generation and validation runs on the caller thread before the
// call is submitted to the EventThread (design §3).

#include <grpcpp/security/credentials.h>

#include <map>
#include <memory>
#include <string>
#include <utility>

namespace grpc {
namespace {

bool IsLegalPluginKeyChar(char c) {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || c == '_' || c == '.' || c == '-';
}

bool IsBinKey(const std::string& key) {
  // Upstream requires a non-empty prefix before "-bin" (validate_metadata.h).
  return key.size() > 4 && key.compare(key.size() - 4, 4, "-bin") == 0;
}

bool IsConnectionOrReservedKey(const std::string& key) {
  static constexpr const char* kDisallowed[] = {
      "te",
      "host",
      "content-type",
      "user-agent",
      "grpc-timeout",
      "grpc-encoding",
      "grpc-accept-encoding",
      "connection",
      "keep-alive",
      "proxy-connection",
      "transfer-encoding",
      "upgrade",
  };
  for (const char* d : kDisallowed) {
    if (key == d) return true;
  }
  return false;
}

bool IsLegalHeaderValue(const std::string& value) {
  for (const char c : value) {
    const auto u = static_cast<unsigned char>(c);
    if (u < 0x20 || u > 0x7E) return false;
  }
  return true;
}

bool ValidateCredentialMetadata(const std::multimap<std::string, std::string>& md) {
  for (const auto& kv : md) {
    const std::string& key = kv.first;
    // Reject empty key, bare "-bin" (upstream requires a non-empty prefix),
    // and reserved/connection-specific HTTP/2 headers.
    if (key.empty() || key == "-bin" || IsConnectionOrReservedKey(key)) return false;
    for (const char c : key) {
      if (!IsLegalPluginKeyChar(c)) return false;
    }
    if (IsBinKey(key)) continue;
    if (!IsLegalHeaderValue(kv.second)) return false;
  }
  return true;
}

class AccessTokenCallCredentials final : public CallCredentials {
 public:
  explicit AccessTokenCallCredentials(std::string access_token)
      : header_value_("Bearer " + std::move(access_token)) {}

  grpc::string DebugString() override { return "AccessTokenCredentials{Token:present}"; }

  Status egrpc_apply_metadata(string_ref /*service_url*/, string_ref /*method_name*/,
                              const AuthContext& /*auth_context*/,
                              std::multimap<std::string, std::string>* metadata,
                              const std::function<Status()>& /*check_abort*/) const override {
    if (!IsLegalHeaderValue(header_value_)) {
      return Status(StatusCode::UNAVAILABLE, "Illegal metadata");
    }
    metadata->emplace("authorization", header_value_);
    return Status();
  }

 private:
  const std::string header_value_;
};

class PluginCallCredentials final : public CallCredentials {
 public:
  explicit PluginCallCredentials(std::unique_ptr<MetadataCredentialsPlugin> plugin)
      : plugin_(std::move(plugin)) {}

  grpc::string DebugString() override {
    return plugin_ ? plugin_->DebugString() : "PluginCallCredentials{null}";
  }

  Status egrpc_apply_metadata(string_ref service_url, string_ref method_name,
                              const AuthContext& auth_context,
                              std::multimap<std::string, std::string>* metadata,
                              const std::function<Status()>& /*check_abort*/) const override {
    if (!plugin_) return Status();
    std::multimap<grpc::string, grpc::string> produced;
    const Status s = plugin_->GetMetadata(service_url, method_name, auth_context, &produced);
    if (!s.ok()) {
      return Status(StatusCode::UNAVAILABLE,
                    "Getting metadata from plugin failed with error: " + s.error_message());
    }
    if (!ValidateCredentialMetadata(produced)) {
      return Status(StatusCode::UNAVAILABLE, "Illegal metadata");
    }
    for (auto& kv : produced) {
      metadata->emplace(kv.first, std::move(kv.second));
    }
    return Status();
  }

 private:
  const std::unique_ptr<MetadataCredentialsPlugin> plugin_;
};

class CompositeCallCredentialsImpl final : public CallCredentials {
 public:
  CompositeCallCredentialsImpl(std::shared_ptr<CallCredentials> creds1,
                               std::shared_ptr<CallCredentials> creds2)
      : creds1_(std::move(creds1)), creds2_(std::move(creds2)) {}

  grpc::string DebugString() override {
    return "CompositeCallCredentials{" + creds1_->DebugString() + ", " + creds2_->DebugString() +
           "}";
  }

  Status egrpc_apply_metadata(string_ref service_url, string_ref method_name,
                              const AuthContext& auth_context,
                              std::multimap<std::string, std::string>* metadata,
                              const std::function<Status()>& check_abort) const override {
    if (check_abort) {
      Status abort_s = check_abort();
      if (!abort_s.ok()) return abort_s;
    }
    Status s1 = creds1_->egrpc_apply_metadata(service_url, method_name, auth_context, metadata,
                                              check_abort);
    if (check_abort) {
      Status abort_s = check_abort();
      if (!abort_s.ok()) return abort_s;
    }
    if (!s1.ok()) return s1;
    Status s2 = creds2_->egrpc_apply_metadata(service_url, method_name, auth_context, metadata,
                                              check_abort);
    if (check_abort) {
      Status abort_s = check_abort();
      if (!abort_s.ok()) return abort_s;
    }
    return s2;
  }

 private:
  const std::shared_ptr<CallCredentials> creds1_;
  const std::shared_ptr<CallCredentials> creds2_;
};

}  // namespace

std::shared_ptr<CallCredentials> AccessTokenCredentials(const grpc::string& access_token) {
  return std::make_shared<AccessTokenCallCredentials>(access_token);
}

std::shared_ptr<CallCredentials> MetadataCredentialsFromPlugin(
    std::unique_ptr<MetadataCredentialsPlugin> plugin) {
  if (!plugin) return nullptr;
  return std::make_shared<PluginCallCredentials>(std::move(plugin));
}

std::shared_ptr<CallCredentials> CompositeCallCredentials(
    const std::shared_ptr<CallCredentials>& creds1,
    const std::shared_ptr<CallCredentials>& creds2) {
  if (!creds1 || !creds2) return nullptr;
  return std::make_shared<CompositeCallCredentialsImpl>(creds1, creds2);
}

std::shared_ptr<ChannelCredentials> CompositeChannelCredentials(
    const std::shared_ptr<ChannelCredentials>& channel_creds,
    const std::shared_ptr<CallCredentials>& call_creds) {
  if (!channel_creds || !call_creds) return nullptr;
  if (!channel_creds->egrpc_secure()) return nullptr;
  std::shared_ptr<CallCredentials> combined = call_creds;
  if (channel_creds->egrpc_call_credentials()) {
    combined = CompositeCallCredentials(channel_creds->egrpc_call_credentials(), call_creds);
  }
  return std::shared_ptr<ChannelCredentials>(
      new ChannelCredentials(true, channel_creds->egrpc_ssl_options(), std::move(combined)));
}

}  // namespace grpc
