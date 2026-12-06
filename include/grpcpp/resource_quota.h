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
  explicit ResourceQuota(const std::string& /*name*/) {}
  ResourceQuota() = default;
  ~ResourceQuota() = default;

  ResourceQuota(const ResourceQuota&) = delete;
  ResourceQuota& operator=(const ResourceQuota&) = delete;

  ResourceQuota& Resize(size_t /*new_size*/) { return *this; }
  ResourceQuota& SetMaxThreads(int /*new_max_threads*/) { return *this; }
  ResourceQuota& SetMaxOutstandingStreams(int /*new_max_outstanding_streams*/) { return *this; }
};

}  // namespace grpc
