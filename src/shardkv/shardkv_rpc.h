#pragma once

#include "rrr.hpp"

#include <errno.h>


namespace janus {

class ShardKvService: public rrr::Service {
public:
    enum {
        PUT = 0x3dca4356,
        APPEND = 0x6775c4e5,
        GET = 0x55da28dd,
        PREPARE = 0x18363403,
        ABORT = 0x34af954d,
        COMMIT = 0x1b961a58,
        UNSAFEGET = 0x511bd465,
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
        if ((ret = svr->reg(PREPARE, this, &ShardKvService::__Prepare__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(ABORT, this, &ShardKvService::__Abort__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(COMMIT, this, &ShardKvService::__Commit__wrapper__)) != 0) {
            goto err;
        }
        if ((ret = svr->reg(UNSAFEGET, this, &ShardKvService::__UnsafeGet__wrapper__)) != 0) {
            goto err;
        }
        return 0;
    err:
        svr->unreg(PUT);
        svr->unreg(APPEND);
        svr->unreg(GET);
        svr->unreg(PREPARE);
        svr->unreg(ABORT);
        svr->unreg(COMMIT);
        svr->unreg(UNSAFEGET);
        return ret;
    }
    // these RPC handler functions need to be implemented by user
    // for 'raw' handlers, remember to reply req, delete req, and sconn->release(); use sconn->run_async for heavy job
    virtual void Put(const uint64_t& op_id, const std::string& key, const std::string& value, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Append(const uint64_t& op_id, const std::string& key, const std::string& value, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Get(const uint64_t& op_id, const std::string& key, uint32_t* ret, std::string* value, rrr::DeferredReply* defer) = 0;
    virtual void Prepare(const uint64_t& tx_id, const std::vector<std::string>& keys, const std::vector<std::string>& read_keys, const std::vector<std::string>& values, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Abort(const uint64_t& tx_id, const std::vector<std::string>& keys, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void Commit(const uint64_t& tx_id, const std::vector<uint64_t>& op_ids, const std::vector<std::string>& keys, const std::vector<std::string>& values, uint32_t* ret, rrr::DeferredReply* defer) = 0;
    virtual void UnsafeGet(const std::string& key, uint32_t* ret, std::string* value, rrr::DeferredReply* defer) = 0;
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
    void __Prepare__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        std::vector<std::string>* in_1 = new std::vector<std::string>;
        req->m >> *in_1;
        std::vector<std::string>* in_2 = new std::vector<std::string>;
        req->m >> *in_2;
        std::vector<std::string>* in_3 = new std::vector<std::string>;
        req->m >> *in_3;
        uint32_t* out_0 = new uint32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete in_3;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Prepare(*in_0, *in_1, *in_2, *in_3, out_0, __defer__);
    }
    void __Abort__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        std::vector<std::string>* in_1 = new std::vector<std::string>;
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
        this->Abort(*in_0, *in_1, out_0, __defer__);
    }
    void __Commit__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        uint64_t* in_0 = new uint64_t;
        req->m >> *in_0;
        std::vector<uint64_t>* in_1 = new std::vector<uint64_t>;
        req->m >> *in_1;
        std::vector<std::string>* in_2 = new std::vector<std::string>;
        req->m >> *in_2;
        std::vector<std::string>* in_3 = new std::vector<std::string>;
        req->m >> *in_3;
        uint32_t* out_0 = new uint32_t;
        auto __marshal_reply__ = [=] {
            *sconn << *out_0;
        };
        auto __cleanup__ = [=] {
            delete in_0;
            delete in_1;
            delete in_2;
            delete in_3;
            delete out_0;
        };
        rrr::DeferredReply* __defer__ = new rrr::DeferredReply(req, sconn, __marshal_reply__, __cleanup__);
        this->Commit(*in_0, *in_1, *in_2, *in_3, out_0, __defer__);
    }
    void __UnsafeGet__wrapper__(rrr::Request* req, rrr::ServerConnection* sconn) {
        std::string* in_0 = new std::string;
        req->m >> *in_0;
        uint32_t* out_0 = new uint32_t;
        std::string* out_1 = new std::string;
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
        this->UnsafeGet(*in_0, out_0, out_1, __defer__);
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
    rrr::Future* async_Prepare(const uint64_t& tx_id, const std::vector<std::string>& keys, const std::vector<std::string>& read_keys, const std::vector<std::string>& values, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardKvService::PREPARE, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
            *__cl__ << keys;
            *__cl__ << read_keys;
            *__cl__ << values;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Prepare(const uint64_t& tx_id, const std::vector<std::string>& keys, const std::vector<std::string>& read_keys, const std::vector<std::string>& values, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Prepare(tx_id, keys, read_keys, values);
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
    rrr::Future* async_Abort(const uint64_t& tx_id, const std::vector<std::string>& keys, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardKvService::ABORT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
            *__cl__ << keys;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Abort(const uint64_t& tx_id, const std::vector<std::string>& keys, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Abort(tx_id, keys);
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
    rrr::Future* async_Commit(const uint64_t& tx_id, const std::vector<uint64_t>& op_ids, const std::vector<std::string>& keys, const std::vector<std::string>& values, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardKvService::COMMIT, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << tx_id;
            *__cl__ << op_ids;
            *__cl__ << keys;
            *__cl__ << values;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 Commit(const uint64_t& tx_id, const std::vector<uint64_t>& op_ids, const std::vector<std::string>& keys, const std::vector<std::string>& values, uint32_t* ret) {
        rrr::Future* __fu__ = this->async_Commit(tx_id, op_ids, keys, values);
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
    rrr::Future* async_UnsafeGet(const std::string& key, const rrr::FutureAttr& __fu_attr__ = rrr::FutureAttr()) {
        rrr::Future* __fu__ = __cl__->begin_request(ShardKvService::UNSAFEGET, __fu_attr__);
        if (__fu__ != nullptr) {
            *__cl__ << key;
        }
        __cl__->end_request();
        return __fu__;
    }
    rrr::i32 UnsafeGet(const std::string& key, uint32_t* ret, std::string* value) {
        rrr::Future* __fu__ = this->async_UnsafeGet(key);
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



