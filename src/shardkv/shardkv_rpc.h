#pragma once

#include "rrr.hpp"

#include <errno.h>


namespace janus {

class ShardKvService: public rrr::Service {
public:
    enum {
        PUT = 0x23a1b0ef,
        APPEND = 0x4bf00834,
        GET = 0x2c77983e,
    };
    int __reg_to__(rrr::Server* svr) {
        int ret = 0;
        if ((ret = svr->reg(PUT, this, &ShardKvService::__Put__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(APPEND, this, &ShardKvService::__Append__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(GET, this, &ShardKvService::__Get__wrapper__)) != 0) {
            goto err;
        }
        return 0;
    err:
        svr->unreg(PUT);
        svr->unreg(APPEND);
        svr->unreg(GET);
        return ret;
    }
    // these RPC handler functions need to be implemented by user
    // for 'raw' handlers, remember to reply req, delete req, and sconn->release(); use sconn->run_async for heavy job
    virtual void Put(const uint64_t& op_id, const std::string& key, const std::string& value, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Append(const uint64_t& op_id, const std::string& key, const std::string& value, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Get(const uint64_t& op_id, const std::string& key, uint32_t* ret, std::string* value, rrr::DeferredReply* defer) = 0;
private:
    void __Put__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        std::string* in_1 = new std::string;
        req->m >> *in_1;
        std::string* in_2 = new std::string;
        req->m >> *in_2;
        uint32_t* out_0 = new uint32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Put(*in_0, *in_1, *in_2, out_0, __defer__);
    }
    void __Append__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        std::string* in_1 = new std::string;
        req->m >> *in_1;
        std::string* in_2 = new std::string;
        req->m >> *in_2;
        uint32_t* out_0 = new uint32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Append(*in_0, *in_1, *in_2, out_0, __defer__);
    }
    void __Get__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        std::string* in_1 = new std::string;
        req->m >> *in_1;
        uint32_t* out_0 = new uint32_t;
        std::string* out_1 = new std::string;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
            *sconn << *out_1;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete out_0;
            delete out_1;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Get(*in_0, *in_1, out_0, out_1, __defer__);
    }
};

class ShardKvProxy {
protected:
    rrr::Client* __cl__;
public:
    ShardKvProxy(rrr::Client* cl): __cl__(cl) { }
    rrr::Future* async_Put(const uint64_t& op_id, const std::string& key, const std::string& value, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardKvService::PUT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << op_id;
            *__cl__ << key;
            *__cl__ << value;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Put(const uint64_t& op_id, const std::string& key, const std::string& value, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Put(op_id, key, value);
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
    rrr::Future* async_Append(const uint64_t& op_id, const std::string& key, const std::string& value, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardKvService::APPEND, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << op_id;
            *__cl__ << key;
            *__cl__ << value;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Append(const uint64_t& op_id, const std::string& key, const std::string& value, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Append(op_id, key, value);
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
    rrr::Future* async_Get(const uint64_t& op_id, const std::string& key, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardKvService::GET, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << op_id;
            *__cl__ << key;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Get(const uint64_t& op_id, const std::string& key, uint32_t* ret, std::string* value) {
        rrr::Future* __fu__ = this->async_Get(op_id, key);
        if (__fu__ == nullptr) {
            return ENOTCONN;
        }
        rrr::i32 __ret__ = __fu__->get_error_code();
        if (__ret__ == 0) {
            __fu__->get_reply() >> *ret;
            __fu__->get_reply() >> *value;
        }
        __fu__->release();
        return __ret__;
    }
};

} // namespace janus



