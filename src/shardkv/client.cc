

#include "client.h"
#include "server.h"

namespace janus {

int ShardKvClient::Op(function<int(uint32_t*)> func) {
  uint64_t t1 = Time::now();
  while (true) {
    uint64_t t2 = Time::now();
    if (t2 - t1 > 10000000) {
      return KV_TIMEOUT;
    }
    uint32_t ret = 0;
    int r1; 
    r1 = func(&ret);
    if (r1 == ETIMEDOUT || ret == KV_TIMEOUT) {
      leader_idx_ = (leader_idx_+1) % 5;
      return KV_TIMEOUT;
    }
    if (ret == KV_SUCCESS) {
      return KV_SUCCESS;
    }
    if (ret == KV_NOTLEADER) {
      leader_idx_ = (leader_idx_+1) % 5;
    }
  }

}

ShardMasterProxy& ShardKvClient::MasterProxy(siteid_t site_id) {
  verify(commo_);
  auto p = (ShardMasterProxy*)commo_->rpc_proxies_.at(site_id);
  return *p; 
}

ShardKvProxy& ShardKvClient::Proxy(siteid_t site_id) {
  verify(commo_);
  auto p = (ShardKvProxy*)commo_->rpc_proxies_.at(site_id);
  return *p; 
}

int ShardKvClient::Put(const string& k, const string& v) {
  uint64_t shard =  Key2Shard(k);
  shard_group_= GetShardGroup(shard);
  Log_debug("shard %lu, shard_group %d", shard, shard_group_);
  return Op([&](uint32_t* r)->int{
    return Proxy(shard_group_+leader_idx_).Put(GetNextOpId(), k, v, r);
  });
}


int ShardKvClient::Append(const string& k, const string& v) {
  uint64_t shard =  Key2Shard(k);
  shard_group_= GetShardGroup(shard);
  return Op([&](uint32_t* r)->int{
    return Proxy(shard_group_+leader_idx_).Append(GetNextOpId(), k, v, r);
  });
}

int ShardKvClient::Get(const string& k, string* v) {
  uint64_t shard =  Key2Shard(k);
  shard_group_= GetShardGroup(shard);
  return Op([&](uint32_t* r)->int{
    return Proxy(shard_group_+leader_idx_).Get(GetNextOpId(), k, r, v);
  });
}

int ShardKvClient::GetShardGroup(uint64_t shard) {
  ShardConfig shard_config;
  uint32_t ret;
  for (int i = 0; i < 5; i++) {
    MasterProxy(i).Query(-1, &ret, &shard_config);
    if (ret == KV_SUCCESS) {
      break;
    }
  }
  auto gid = shard_config.shard_group_map_[shard];
  uint64_t site_id = shard_config.group_servers_map_[gid][0];
  for (auto p : shard_config.group_servers_map_[gid]) {
    if (p < site_id) {
      site_id = p;
    }
  }
  return (int)site_id;
}

uint64_t ShardKvClient::TxBegin() {
  // Insert your code
  return 0;
}

int ShardKvClient::TxPut(const uint64_t tx_id, const string& k, const string& v) {
  // Insert your code
  return KV_SUCCESS;
}

int ShardKvClient::TxGet(const uint64_t tx_id, const string& k, string* v) {
  // Insert your code
  return KV_SUCCESS;
}

int ShardKvClient::TxCommit(const uint64_t tx_id) {
  // Insert your code
  return TX_NOTFOUND;
}

int ShardKvClient::TxAbort(const uint64_t tx_id) {
  // Insert your code
  return TX_NOTFOUND;
}

} // namesapce janus;