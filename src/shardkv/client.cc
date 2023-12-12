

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
  tx_id_counter_++;
  return tx_id_counter_;
}

int ShardKvClient::TxPut(const uint64_t tx_id, const string& k, const string& v) {
  // Insert your code
  Log_debug("put tx_id %lu, k %s, v %s", tx_id, k.c_str(), v.c_str());
  tx_id_map_[tx_id].push_back(make_pair(k, v));
  tx_id_op_id[tx_id].push_back(make_pair(k, GetNextOpId()));
  return KV_SUCCESS;
}

int ShardKvClient::TxGet(const uint64_t tx_id, const string& k, string* v) {
  // Insert your code
  Log_debug("get tx_id %lu, k %s", tx_id, k.c_str());
  vector<pair<string, string>> tx = tx_id_map_[tx_id];
  for (auto p : tx) {
    if (p.first == k) {
      *v = p.second;
      tx_id_map_[tx_id].push_back(make_pair(k, ""));
      tx_id_op_id[tx_id].push_back(make_pair(k, GetNextOpId()));
      return KV_SUCCESS;
    }
  }
  uint64_t shard =  Key2Shard(k);
  shard_group_= GetShardGroup(shard);
  auto ret = Op([&](uint32_t* r)->int{
    return Proxy(shard_group_+leader_idx_).UnsafeGet(k, r, v);
  });
  if (ret == KV_SUCCESS) {
    tx_id_map_[tx_id].push_back(make_pair(k, ""));
    tx_id_map_read_[tx_id].push_back(make_pair(k, *v));
    tx_id_op_id[tx_id].push_back(make_pair(k, GetNextOpId()));
    return KV_SUCCESS;
  }
  return ret;
}

int ShardKvClient::TxCommit(const uint64_t tx_id) {
  // Insert your code
  Log_debug("commit tx_id %lu", tx_id);
  if (tx_id_map_.find(tx_id) != tx_id_map_.end()) {
    if (tx_lock_ == true) {
      tx_id_map_.erase(tx_id);
      tx_id_op_id.erase(tx_id);
      tx_id_map_read_.erase(tx_id);
      return TX_ABORTED;
    }
    tx_lock_ = true;
    // Shard the transaction
    vector<pair<string, string>> tx = tx_id_map_[tx_id];
    map<int, vector<pair<string, string>>> shard_map;
    for (auto p : tx) {
      uint64_t shard = Key2Shard(p.first);
      shard_map[GetShardGroup(shard)].push_back(p);
    }

    vector<pair<string, string>> tx_read = tx_id_map_read_[tx_id];
    map<int, vector<pair<string, string>>> shard_map_read;
    for (auto p : tx_read) {
      uint64_t shard = Key2Shard(p.first);
      shard_map_read[GetShardGroup(shard)].push_back(p);
    }

    vector<pair<string, uint64_t>> op_ids = tx_id_op_id[tx_id];
    map<int, vector<pair<string, uint64_t>>> shard_map_op_id;
    for (auto p : op_ids) {
      uint64_t shard = Key2Shard(p.first);
      shard_map_op_id[GetShardGroup(shard)].push_back(p);
    }

    // Prepare all shard leaders
    int abort = 0;
    for (auto p : shard_map) {
      vector<string> keys;
      vector<string> read_keys;
      vector<string> vals;
      for (auto q : p.second) {
        keys.push_back(q.first);
      }
      for (auto q : shard_map_read[p.first]) {
        read_keys.push_back(q.first);
        vals.push_back(q.second);
      }
      auto ret = Op([&](uint32_t* r)->int{
        return Proxy(p.first+leader_idx_).Prepare(tx_id, keys, read_keys, vals, r);
      });

      if (ret == KV_SUCCESS) {
        continue;
      } else {
        abort = 1;
      }
    }
    if (abort == 1) {
      for (auto p : shard_map) {
        vector<string> keys;
        for (auto q : p.second) {
          keys.push_back(q.first);
        }
        auto ret = Op([&](uint32_t* r)->int{
          return Proxy(p.first+leader_idx_).Abort(tx_id, keys, r);
        });
      }
      tx_id_map_.erase(tx_id);
      tx_id_op_id.erase(tx_id);
      tx_id_map_read_.erase(tx_id);
      tx_lock_ = false;
      return TX_ABORTED;
    }

    // Commit all shard leaders
    for (auto p : shard_map) {
      vector<uint64_t> op_ids;
      vector<string> keys;
      vector<string> vals;
      for (auto q : p.second) {
        keys.push_back(q.first);
        vals.push_back(q.second);
        Log_debug("commit tx_id %lu, shard %d, k %s, v %s", tx_id, p.first, q.first.c_str(), q.second.c_str());
      }
      for (auto q : shard_map_op_id[p.first]) {
        op_ids.push_back(q.second);
      }
      auto ret = Op([&](uint32_t* r)->int{
        return Proxy(p.first+leader_idx_).Commit(tx_id, op_ids, keys, vals, r);
      });
      verify(ret == KV_SUCCESS);
    }

    tx_id_map_.erase(tx_id);
    tx_id_op_id.erase(tx_id);
    tx_id_map_read_.erase(tx_id);
    tx_lock_ = false;
    return TX_COMMITTED;
  }
  return TX_NOTFOUND;
}

int ShardKvClient::TxAbort(const uint64_t tx_id) {
  // Insert your code
  Log_debug("abort tx_id %lu", tx_id);
  if (tx_id_map_read_.find(tx_id) != tx_id_map_read_.end()) {
    tx_id_map_read_.erase(tx_id);
  }
  if (tx_id_map_.find(tx_id) != tx_id_map_.end()) {
    tx_id_map_.erase(tx_id);
    tx_id_op_id.erase(tx_id);
    return TX_ABORTED;
  }
  return TX_NOTFOUND;
}

} // namesapce janus;