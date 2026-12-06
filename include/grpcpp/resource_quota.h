// egrpc grpcpp shim — grpc::ResourceQuota: accept-and-ignore compatibility stub
// matching upstream <grpcpp/resource_quota.h>. egrpc uses a single EventThread
// per channel and bounded per-stream queues (design §3, §5.4), so upstream's
// thread-pool / memory-pool quota has no effect. Header-only.
#pragma once

#include <grpcpp/support/config.h>

#include <cstddef>
#include <string>

namespace grpc {

class ResourceQuota final {
 public:
  explicit ResourceQuota(const std::string& name) : name_(name) {}
  ResourceQuota() = default;
  ~ResourceQuota() = default;

  ResourceQuota(const ResourceQuota&) = delete;
  ResourceQuota& operator=(const ResourceQuota&) = delete;

  ResourceQuota& Resize(size_t new_size) {
    max_size_ = new_size;
    return *this;
  }

  ResourceQuota& SetMaxThreads(int new_max_threads) {
    max_threads_ = new_max_threads;
    return *this;
  }

  ResourceQuota& SetMaxOutstandingStreams(int new_max_outstanding_streams) {
    max_outstanding_streams_ = new_max_outstanding_streams;
    return *this;
  }

  // --- egrpc shim internal --------------------------------------------------
  const std::string& egrpc_name() const { return name_; }
  size_t egrpc_max_size() const { return max_size_; }
  int egrpc_max_threads() const { return max_threads_; }
  int egrpc_max_outstanding_streams() const { return max_outstanding_streams_; }

 private:
  std::string name_;
  size_t max_size_ = 0;
  int max_threads_ = 0;
  int max_outstanding_streams_ = 0;
};

}  // namespace grpc
