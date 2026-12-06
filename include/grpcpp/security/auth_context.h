// egrpc grpcpp shim — grpc::AuthContext / AuthPropertyIterator matching
// upstream <grpcpp/security/auth_context.h>. Passed to
// MetadataCredentialsPlugin::GetMetadata(). Header-only.
#pragma once

#include <grpcpp/support/config.h>
#include <grpcpp/support/string_ref.h>

#include <cstddef>
#include <iterator>
#include <string>
#include <utility>
#include <vector>

namespace grpc {

using AuthProperty = std::pair<string_ref, string_ref>;

class AuthPropertyIterator {
 public:
  using iterator_category = std::forward_iterator_tag;
  using value_type = const AuthProperty;
  using pointer = void;
  using reference = void;
  using difference_type = std::ptrdiff_t;

  AuthPropertyIterator() = default;
  explicit AuthPropertyIterator(std::vector<std::pair<std::string, std::string>>::const_iterator it)
      : it_(it), valid_(true) {}

  AuthPropertyIterator& operator++() {
    ++it_;
    return *this;
  }
  AuthPropertyIterator operator++(int) {
    AuthPropertyIterator tmp = *this;
    ++it_;
    return tmp;
  }
  bool operator==(const AuthPropertyIterator& rhs) const {
    if (!valid_ && !rhs.valid_) return true;
    if (valid_ != rhs.valid_) return false;
    return it_ == rhs.it_;
  }
  bool operator!=(const AuthPropertyIterator& rhs) const { return !(*this == rhs); }
  AuthProperty operator*() const {
    return AuthProperty(string_ref(it_->first), string_ref(it_->second));
  }

 private:
  std::vector<std::pair<std::string, std::string>>::const_iterator it_{};
  bool valid_ = false;
};

// Authentication information for a channel/call. In egrpc, call credentials run
// on the caller thread before RPC submission (never on the EventThread, design
// §3), so the AuthContext passed to MetadataCredentialsPlugin::GetMetadata()
// reports transport_security_type="ssl" with no post-handshake peer identity.
class AuthContext {
 public:
  virtual ~AuthContext() = default;

  virtual bool IsPeerAuthenticated() const = 0;
  virtual std::vector<grpc::string_ref> GetPeerIdentity() const = 0;
  virtual std::string GetPeerIdentityPropertyName() const = 0;
  virtual std::vector<grpc::string_ref> FindPropertyValues(const std::string& name) const = 0;
  virtual AuthPropertyIterator begin() const = 0;
  virtual AuthPropertyIterator end() const = 0;
  virtual void AddProperty(const std::string& key, const string_ref& value) = 0;
  virtual bool SetPeerIdentityPropertyName(const std::string& name) = 0;
};

namespace internal {

class SimpleAuthContext final : public AuthContext {
 public:
  SimpleAuthContext() { properties_.emplace_back("transport_security_type", "ssl"); }

  bool IsPeerAuthenticated() const override { return !peer_identity_property_name_.empty(); }

  std::vector<grpc::string_ref> GetPeerIdentity() const override {
    if (peer_identity_property_name_.empty()) return {};
    return FindPropertyValues(peer_identity_property_name_);
  }

  std::string GetPeerIdentityPropertyName() const override { return peer_identity_property_name_; }

  std::vector<grpc::string_ref> FindPropertyValues(const std::string& name) const override {
    std::vector<grpc::string_ref> values;
    for (const auto& kv : properties_) {
      if (kv.first == name) values.emplace_back(kv.second);
    }
    return values;
  }

  AuthPropertyIterator begin() const override { return AuthPropertyIterator(properties_.begin()); }
  AuthPropertyIterator end() const override { return AuthPropertyIterator(properties_.end()); }

  void AddProperty(const std::string& key, const string_ref& value) override {
    properties_.emplace_back(
        key, value.empty() ? std::string() : std::string(value.data(), value.size()));
  }

  bool SetPeerIdentityPropertyName(const std::string& name) override {
    if (name.empty()) return false;
    peer_identity_property_name_ = name;
    return true;
  }

 private:
  std::vector<std::pair<std::string, std::string>> properties_;
  std::string peer_identity_property_name_;
};

}  // namespace internal
}  // namespace grpc
