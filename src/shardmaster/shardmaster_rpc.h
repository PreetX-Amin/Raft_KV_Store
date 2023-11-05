#pragma once

#include "rrr.hpp"

#include <errno.h>


namespace janus {

class ShardMasterService: public rrr::Service {
public:
    enum {
        JOIN = 0x1120604d,
        LEAVE = 0x643c6840,
        MOVE = 0x361e0bb6,
        QUERY = 0x635c7959,
    };
    int __reg_to__(rrr::Server* svr) {
        int ret = 0;
        if ((ret = svr->reg(JOIN, this, &ShardMasterService::__Join__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(LEAVE, this, &ShardMasterService::__Leave__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(MOVE, this, &ShardMasterService::__Move__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(QUERY, this, &ShardMasterService::__Query__wrapper__)) != 0) {
            goto err;
        }
        return 0;
    err:
        svr->unreg(JOIN);
        svr->unreg(LEAVE);
        svr->unreg(MOVE);
        svr->unreg(QUERY);
        return ret;
    }
    // these RPC handler functions need to be implemented by user
    // for 'raw' handlers, remember to reply req, delete req, and sconn->release(); use sconn->run_async for heavy job
    virtual void Join(const std::map<uint32_t, std::vector<uint32_t>>& gid_server_map, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Leave(const std::vector<uint32_t>& gids, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Move(const int32_t& shard, const uint32_t& gid, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Query(const int32_t& config_no, uint32_t* ret, ShardConfig* config, rrr::DeferredReply* defer) = 0;
private:
    void __Join__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        std::map<uint32_t, std::vector<uint32_t>>* in_0 = new std::map<uint32_t, std::vector<uint32_t>>;
        req->m >> *in_0;
        uint32_t* out_0 = new uint32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Join(*in_0, out_0, __defer__);
    }
    void __Leave__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        std::vector<uint32_t>* in_0 = new std::vector<uint32_t>;
        req->m >> *in_0;
        uint32_t* out_0 = new uint32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Leave(*in_0, out_0, __defer__);
    }
    void __Move__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        int32_t* in_0 = new int32_t;
        req->m >> *in_0;
        uint32_t* in_1 = new uint32_t;
        req->m >> *in_1;
        uint32_t* out_0 = new uint32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Move(*in_0, *in_1, out_0, __defer__);
    }
    void __Query__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        int32_t* in_0 = new int32_t;
        req->m >> *in_0;
        uint32_t* out_0 = new uint32_t;
        ShardConfig* out_1 = new ShardConfig;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Query(*in_0, out_0, out_1, __defer__);
    }
};

class ShardMasterProxy {
protected:
    rrr::Client* __cl__;
public:
    ShardMasterProxy(rrr::Client* cl): __cl__(cl) { }
    rrr::Future* async_Join(const std::map<uint32_t, std::vector<uint32_t>>& gid_server_map, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardMasterService::JOIN, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << gid_server_map;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Join(const std::map<uint32_t, std::vector<uint32_t>>& gid_server_map, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Join(gid_server_map);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_Leave(const std::vector<uint32_t>& gids, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardMasterService::LEAVE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << gids;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Leave(const std::vector<uint32_t>& gids, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Leave(gids);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_Move(const int32_t& shard, const uint32_t& gid, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardMasterService::MOVE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << shard;
            *__cl__ << gid;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Move(const int32_t& shard, const uint32_t& gid, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Move(shard, gid);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
        }
        __fu__->release();
        return __ret__;
    }
    rrr::Future* async_Query(const int32_t& config_no, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardMasterService::QUERY, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << config_no;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Query(const int32_t& config_no, uint32_t* ret, ShardConfig* config) {
        rrr::Future* __fu__ = this->async_Query(config_no);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
            __fu__->get_reply() >> *config;
        }
        __fu__->release();
        return __ret__;
    }
};

} // namespace janus



