
#pragma once

#include "../deptran/__dep__.h"
#include "shardkv_rpc.h"
#include "../shardmaster/service.h"

namespace janus {

class Communicator;
class ShardKvClient {
 public: 
  Communicator* commo_ = nullptr;
  int leader_idx_ = 0;
  int shard_group_ = 0;
  uint32_t cli_id_{UINT32_MAX};
  uint64_t counter_{0};
  map<uint64_t, vector<pair<string, string>>> tx_id_map_;
  map<uint64_t, vector<pair<string, uint64_t>>> tx_id_op_id;
  map<uint64_t, vector<pair<string, string>>> tx_id_map_read_;
  uint64_t tx_id_counter_{0};
  bool_t tx_lock_{false};

  ShardKvProxy& Proxy(siteid_t site_id);
  ShardMasterProxy& MasterProxy(siteid_t site_id);
  int Op(function<int(uint32_t*)>);
  int Put(const string& k, const string& v);
  int Get(const string& k, string* v);
  int Append(const string& k, const string& v);
  int GetShardGroup(uint64_t shard);

  uint64_t TxBegin();
  int TxPut(const uint64_t tx_id, const string& k, const string& v);
  int TxGet(const uint64_t tx_id, const string& k, string* v);
  int TxCommit(const uint64_t tx_id);
  int TxAbort(const uint64_t tx_id);
  
  uint64_t GetNextOpId() {
    verify(cli_id_ != UINT32_MAX);
    uint64_t ret = cli_id_;
    ret = ret << 32;
    counter_++;
    ret = ret + counter_; 
    return ret;
  }

  // lab_shard: do not change this function
  shardid_t Key2Shard(string key) {
    shardid_t shard = 0;
    verify(key.length()>0);
    char x = key[0];
    shard = x - '0';
	  shard %= 10; // N shards is 10
	  return shard;
  }

};

} // namespace janus