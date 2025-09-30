/*
 * Copyright (c) 2025 Li Auto Inc. and its affiliates
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <asio.hpp>
#include <chrono>
#include <functional>
#include <queue>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <cmath>
#include <limits>

#include <client/ProxyMB.h>
#include <transports/ProxyTransport.h>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include "../strategies/ThreadPoolStrategy.h"

namespace vbs {
namespace rpc {
namespace transport {

class asio_io_context_impl : public asio::io_context {
 public:
    asio_io_context_impl() : asio::io_context() {}
    ~asio_io_context_impl() {}
};

class asio_io_context_work_impl : public asio::io_context::work {
 public:
    asio_io_context_work_impl(asio_io_context_impl& io_context) : asio::io_context::work(io_context) {}
    ~asio_io_context_work_impl() {}
};

class asio_steady_timer_impl : public asio::steady_timer {
 public:
    asio_steady_timer_impl(asio_io_context_impl& io_context) : asio::steady_timer(io_context) {}
    ~asio_steady_timer_impl() {}
};

RpcAsyncTask::RpcAsyncTask(std::string& in_interface_name, std::string& in_operation_name, CallbackFunctionImpl func,
                           std::chrono::nanoseconds timeout, asio_io_context_impl* io_context, size_t id,
                           ProxyTransport* in_proxy_transport)
    : func_(func),
      timeout_(timeout),
      timer_(new asio_steady_timer_impl(*io_context)),
      interface_name(in_interface_name),
      operation_name(in_operation_name),
      m_proxyTransport(in_proxy_transport),
      id_(id),
      stream_flag(4),
      seqnum(0),
      executed_(false),
      recv_pkt(false) {}

RpcAsyncTask::~RpcAsyncTask() {
    std::unique_lock<std::mutex> lock(mutex_cond);
    if (!is_canceled) {
        cond_executed.wait_for(lock, std::chrono::seconds(1), [this]() { return is_canceled; });
    }
    if (timer_) {
        delete timer_;
        timer_ = nullptr;
    }
}

void RpcAsyncTask::run() {
    executed_ = false;
    is_canceled = false;
    timer_->expires_after(timeout_);
    timer_->async_wait([&](const std::error_code& ec) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!ec && !executed_) {
                RpcLogWarning(RPC_CLIENT, "timer of async task is timeout");
                execute(vbs::rpc::ReturnMessage::TIMEOUT);
                // func_(vbs::rpc::ReturnMessage::TIMEOUT, nullptr);
            }
        }
        {
            std::unique_lock<std::mutex> lock(mutex_cond);
            is_canceled = true;
            cond_executed.notify_one();
        }
    });
}

void RpcAsyncTask::cancel() {
    executed_ = true;  // 标记任务已被取消
    timer_->cancel();  // 取消定时器
}

bool RpcAsyncTask::isExecuted() const {
    return executed_;
}

void RpcAsyncTaskNormal::execute(int32_t rpcErrno) {
    if (rpcErrno == vbs::rpc::ReturnMessage::TIMEOUT) {
        func_(rpcErrno, nullptr);
        cancel();
        return;
    }
    int32_t usr_ret = 0;
    if (executed_ && (recv_pkt == false)) {
        seqnum = 0;
        if (m_proxyTransport->heartbeat_flag > m_proxyTransport->m_proxyMB->m_heartbeat_threshold_count) {
            RpcLogWarning(RPC_CLIENT, "remote server is not responding");  // LCOV_EXCL_START
            try {
                func_(vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        } else {
            RpcLogWarning(RPC_CLIENT, "remote func timeout");
            try {
                func_(vbs::rpc::ReturnMessage::TIMEOUT, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        }
    } else if ((!executed_) && (m_proxyTransport->close_flag == false)) {
        int32_t code = m_proxyTransport->msg_head.msg_type;
        size_t responseBufferUse = 0;
        char* responsebuf = (char*)calloc(m_proxyTransport->msg_head.body_len, sizeof(char));
        if (responsebuf == NULL) {
            RpcLogWarning(RPC_CLIENT, "calloc out of resources");
            try {
                func_(vbs::rpc::ReturnMessage::OUT_OF_RESOURCES, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        }
        int retCode = m_proxyTransport->receive(responsebuf, m_proxyTransport->msg_head.body_len, responseBufferUse);
        recv_pkt = false;
        m_proxyTransport->recv_lock.unlock();
        if (retCode >= 0) {
            if (responseBufferUse > 0) {
                vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
                vbsutil::ecdr::Cdr dcdr(cdrBuffer);
                if ((code == 3) || (code == 4)) {
                    std::string interface_name_r, operation_name_r;
                    try {
                        dcdr.deserialize(interface_name_r);
                        dcdr.deserialize(operation_name_r);
                    } catch (const std::exception& ex) {  // LCOV_EXCL_START
                        RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                                    "async send handle get interface&operation name caught exception: "
                                        << ex.what());  // LCOV_EXCL_STOP
                    }
                    // find dcdr class
                    if (interface_name_r.compare(interface_name) == 0 &&
                        operation_name_r.compare(operation_name) == 0) {
                        std::string class_name = interface_name_r + operation_name_r;
                        auto response_class = m_proxyTransport->m_proxyMB->createInstance(class_name);
                        if (response_class != nullptr) {
                            response_class->deserialize(dcdr);
                        }
                        usr_ret = vbs::rpc::ReturnMessage::OK;
                        try {
                            int32_t server_func_ret;
                            uint32_t msg_tail;
                            dcdr >> server_func_ret;
                            dcdr >> msg_tail;
                            usr_ret = server_func_ret;
                            if (msg_tail != RPCTAIL_MAGICNUM) {
                                RpcLogWarning(RPC_CLIENT, "remote msg tail err tail is: "
                                                              << std::to_string(msg_tail)  // LCOV_EXCL_START
                                                              << " local msg tail is"
                                                              << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_STOP
                            }
                        } catch (...) {                                                             // LCOV_EXCL_START
                            RpcLogInfo(RPC_CLIENT, "remote rpc server dose not support msg tail");  // LCOV_EXCL_STOP
                        }
                        try {
                            func_(usr_ret, response_class);
                        } catch (...) {
                            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                        "catch exception from user callback");
                        }
                        delete response_class;
                        m_proxyTransport->Client_Stat_Record.rep_success_num++;
                        if (code == 4) {
                            free(responsebuf);
                            seqnum = 0;
                            cancel();  // 取消定时器
                            RpcLogDebug(RPC_CLIENT, "Async Task " << id_ << " executed immediately.");
                            return;
                        } else {
                            free(responsebuf);
                            timer_->expires_after(timeout_);
                            RpcLogDebug(RPC_CLIENT, "Async Task " << id_ << " executed immediately.");
                            return;
                        }
                    } else {
                        m_proxyTransport->Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                        RpcLogWarning(RPC_CLIENT, "ERROR: Bad reply, reply to other operation"
                                                      << " err name is: " << interface_name_r << operation_name_r
                                                      << " real name is: " << interface_name << operation_name);
                        usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;
                        try {
                            func_(usr_ret, nullptr);  // LCOV_EXCL_STOP
                        } catch (...) {
                            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                        "catch exception from user callback");
                        }
                    }
                } else if (code == -1) {
                    m_proxyTransport->Client_Stat_Record.rep_fail_num++;
                    int32_t err_return;
                    std::string errormsg;
                    try {
                        dcdr.deserialize(err_return);
                        dcdr.deserialize(errormsg);
                        RpcLogWarning(RPC_CLIENT, "server return : " << err_return << " err: " << errormsg.data());
                    } catch (const std::exception& ex) {  // LCOV_EXCL_START
                        RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::DESERIALIZE_FAILED,
                                    "async send handle code -1 caught exception: " << ex.what());
                        err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;  // LCOV_EXCL_STOP
                    }
                    usr_ret = err_return;
                    try {
                        func_(usr_ret, nullptr);
                    } catch (...) {
                        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
                    }
                    free(responsebuf);
                    seqnum = 0;
                    cancel();  // 取消定时器
                    return;
                } else {
                    m_proxyTransport->Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                    RpcLogWarning(RPC_CLIENT, "ERROR: CDR message is not a reply or error message");
                    usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;
                    try {
                        func_(usr_ret, nullptr);
                    } catch (...) {
                        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
                    }
                    free(responsebuf);
                    seqnum = 0;
                    cancel();  // 取消定时器
                    return;    // LCOV_EXCL_STOP
                }
            }
        } else {
            usr_ret = vbs::rpc::ReturnMessage::CONNECTION_CLOSE;  // LCOV_EXCL_START
            try {
                func_(usr_ret, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        }
        free(responsebuf);  // LCOV_EXCL_STOP
    } else if ((!executed_) && (m_proxyTransport->close_flag == true)) {
        seqnum = 0;
        m_proxyTransport->recv_lock.unlock();
        RpcLogWarning(RPC_CLIENT, "connection close and clean async wait");
        try {
            func_(vbs::rpc::ReturnMessage::CONNECTION_CLOSE, nullptr);
        } catch (...) {
            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
        }
        cancel();  // 取消定时器
        return;
    }
}

void RpcAsyncTaskUnified::execute(int32_t rpcErrno) {
    if (rpcErrno == vbs::rpc::ReturnMessage::TIMEOUT) {
        func_(rpcErrno, nullptr);
        cancel();
        return;
    }

    int32_t usr_ret = 0;
    if (executed_ && (recv_pkt == false)) {
        seqnum = 0;
        if (m_proxyTransport->heartbeat_flag > m_proxyTransport->m_proxyMB->m_heartbeat_threshold_count) {
            RpcLogWarning(RPC_CLIENT, "remote server is not responding");
            try {
                func_(vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        } else {
            RpcLogWarning(RPC_CLIENT, "remote func timeout");
            try {
                func_(vbs::rpc::ReturnMessage::TIMEOUT, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        }
    } else if ((!executed_) && (m_proxyTransport->close_flag == false)) {
        int32_t code = m_proxyTransport->msg_head.msg_type;
        size_t responseBufferUse = m_proxyTransport->rpc_message_size;
        char* responsebuf = m_proxyTransport->rpc_message;
        recv_pkt = false;
        m_proxyTransport->recv_lock.unlock();

        if (m_proxyTransport->rpc_message_size == m_proxyTransport->msg_head.body_len) {
            if (responseBufferUse > 0) {
                vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
                vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                if ((code == 3) || (code == 4)) {
                    std::string interface_name_r, operation_name_r;
                    try {
                        dcdr.deserialize(interface_name_r);
                        dcdr.deserialize(operation_name_r);
                    } catch (const std::exception& ex) {  // LCOV_EXCL_START
                        RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                    "async send handle get interface&operation name caught exception: "
                                        << ex.what());  // LCOV_EXCL_STOP
                    }
                    // find dcdr class
                    if (interface_name_r.compare(interface_name) == 0 &&
                        operation_name_r.compare(operation_name) == 0) {
                        std::string class_name = interface_name_r + operation_name_r;
                        auto response_class = m_proxyTransport->m_proxyMB->createInstance(class_name);
                        if (response_class != nullptr) {
                            response_class->deserialize(dcdr);
                        }
                        usr_ret = vbs::rpc::ReturnMessage::OK;
                        try {
                            int32_t server_func_ret;
                            uint32_t msg_tail;
                            dcdr >> server_func_ret;
                            dcdr >> msg_tail;
                            usr_ret = server_func_ret;

                            if (msg_tail != RPCTAIL_MAGICNUM) {
                                RpcLogWarning(RPC_CLIENT, "remote msg tail err tail is: "
                                                              << std::to_string(msg_tail)  // LCOV_EXCL_START
                                                              << " local msg tail is"
                                                              << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_STOP
                            }
                        } catch (...) {                                                             // LCOV_EXCL_START
                            RpcLogInfo(RPC_CLIENT, "remote rpc server dose not support msg tail");  // LCOV_EXCL_STOP
                        }
                        try {
                            func_(usr_ret, response_class);
                        } catch (...) {
                            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                        "catch exception from user callback");
                        }
                        delete response_class;
                        m_proxyTransport->Client_Stat_Record.rep_success_num++;
                        if (code == 4) {
                            seqnum = 0;
                            cancel();  // 取消定时器
                            RpcLogDebug(RPC_CLIENT, "Async Task " << id_ << " executed immediately.");
                            return;
                        } else {
                            timer_->expires_after(timeout_);
                            RpcLogDebug(RPC_CLIENT, "Async Task " << id_ << " executed immediately.");
                            return;
                        }
                    } else {
                        m_proxyTransport->Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                        RpcLogWarning(RPC_CLIENT, "ERROR: Bad reply, reply to other operation"
                                                      << " err name is: " << interface_name_r << operation_name_r
                                                      << " real name is: " << interface_name << operation_name);
                        usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;
                        try {
                            func_(usr_ret, nullptr);  // LCOV_EXCL_STOP
                        } catch (...) {
                            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                        "catch exception from user callback");
                        }
                    }
                } else if (code == -1) {
                    m_proxyTransport->Client_Stat_Record.rep_fail_num++;
                    int32_t err_return;
                    std::string errormsg;
                    try {
                        dcdr.deserialize(err_return);
                        dcdr.deserialize(errormsg);
                        RpcLogInfo(RPC_CLIENT, "server return : " << err_return << " err: " << errormsg.data());
                    } catch (const std::exception& ex) {  // LCOV_EXCL_START
                        RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                    "async send handle code -1 caught exception: " << ex.what());
                        err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;  // LCOV_EXCL_STOP
                    }
                    usr_ret = err_return;
                    try {
                        func_(usr_ret, nullptr);
                    } catch (...) {
                        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
                    }
                    seqnum = 0;
                    cancel();  // 取消定时器
                    return;
                } else {
                    m_proxyTransport->Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                    RpcLogWarning(RPC_CLIENT, "ERROR: CDR message is not a reply or error message");
                    usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;
                    try {
                        func_(usr_ret, nullptr);
                    } catch (...) {
                        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
                    }
                    seqnum = 0;
                    cancel();  // 取消定时器
                    return;    // LCOV_EXCL_STOP
                }
            }
        } else {
            usr_ret = vbs::rpc::ReturnMessage::CONNECTION_CLOSE;  // LCOV_EXCL_START
            try {
                func_(usr_ret, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        }
    } else if ((!executed_) && (m_proxyTransport->close_flag == true)) {
        seqnum = 0;
        m_proxyTransport->recv_lock.unlock();
        RpcLogInfo(RPC_CLIENT, "connection close and clean async wait");
        try {
            func_(vbs::rpc::ReturnMessage::CONNECTION_CLOSE, nullptr);
        } catch (...) {
            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
        }
        cancel();  // 取消定时器
        return;    // LCOV_EXCL_STOP
    }
}

void RpcAsyncTaskRtps::execute(int32_t rpcErrno) {
    if (rpcErrno == vbs::rpc::ReturnMessage::TIMEOUT) {
        func_(rpcErrno, nullptr);
        cancel();
        return;
    }

    int32_t usr_ret = 0;
    if (executed_) {
        seqnum = 0;
        if (m_proxyTransport->heartbeat_flag > m_proxyTransport->m_proxyMB->m_heartbeat_threshold_count) {
            RpcLogWarning(RPC_CLIENT, "remote server is not responding");
            try {
                func_(vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        } else {
            RpcLogWarning(RPC_CLIENT, "remote func timeout");
            try {
                func_(vbs::rpc::ReturnMessage::TIMEOUT, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        }
    } else if ((!executed_) && (m_proxyTransport->close_flag == false)) {
        int32_t code = m_proxyTransport->msg_head.msg_type;
        size_t responseBufferUse = m_proxyTransport->rpc_message_size;
        char* responsebuf = m_proxyTransport->rpc_message;
        m_proxyTransport->recv_lock.unlock();

        if (m_proxyTransport->rpc_message_size == m_proxyTransport->msg_head.body_len) {
            if (responseBufferUse > 0) {
                vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
                vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                if ((code == 3) || (code == 4)) {
                    std::string interface_name_r, operation_name_r;
                    try {
                        dcdr.deserialize(interface_name_r);
                        dcdr.deserialize(operation_name_r);
                    } catch (const std::exception& ex) {  // LCOV_EXCL_START
                        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                    "async send handle get interface&operation name caught exception: " << ex.what());
                    }  // LCOV_EXCL_STOP
                    // find dcdr class
                    if (interface_name_r.compare(interface_name) == 0 &&
                        operation_name_r.compare(operation_name) == 0) {
                        std::string class_name = interface_name_r + operation_name_r;
                        auto response_class = m_proxyTransport->m_proxyMB->createInstance(class_name);
                        if (response_class != nullptr) {
                            response_class->deserialize(dcdr);
                        }
                        usr_ret = vbs::rpc::ReturnMessage::OK;
                        try {
                            int32_t server_func_ret;
                            uint32_t msg_tail;
                            dcdr >> server_func_ret;
                            dcdr >> msg_tail;
                            usr_ret = server_func_ret;

                            if (msg_tail != RPCTAIL_MAGICNUM) {
                                RpcLogWarning(RPC_CLIENT, "remote msg tail err tail is: "
                                                              << std::to_string(msg_tail)  // LCOV_EXCL_START
                                                              << " local msg tail is"
                                                              << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_STOP
                            }
                        } catch (...) {  // LCOV_EXCL_START
                            RpcLogInfo(RPC_CLIENT, "remote rpc server dose not support msg tail");
                        }  // LCOV_EXCL_STOP
                        try {
                            func_(usr_ret, response_class);
                        } catch (...) {
                            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                        "catch exception from user callback");
                        }
                        delete response_class;
                        m_proxyTransport->Client_Stat_Record.rep_success_num++;
                        if (code == 4) {
                            seqnum = 0;
                            cancel();  // 取消定时器
                            RpcLogDebug(RPC_CLIENT, "Async Task " << id_ << " executed immediately.");
                            return;
                        } else {
                            timer_->expires_after(timeout_);
                            RpcLogDebug(RPC_CLIENT, "Async Task " << id_ << " executed immediately.");
                            return;
                        }
                    } else {
                        m_proxyTransport->Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                        RpcLogWarning(RPC_CLIENT, "ERROR: Bad reply, reply to other operation"
                                                      << " err name is: " << interface_name_r << operation_name_r
                                                      << " real name is: " << interface_name << operation_name);
                        usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;
                        try {
                            func_(usr_ret, nullptr);
                        } catch (...) {
                            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                        "catch exception from user callback");
                        }
                    }  // LCOV_EXCL_STOP
                } else if (code == -1) {
                    m_proxyTransport->Client_Stat_Record.rep_fail_num++;
                    int32_t err_return;
                    std::string errormsg;
                    try {
                        dcdr.deserialize(err_return);
                        dcdr.deserialize(errormsg);
                        RpcLogInfo(RPC_CLIENT, "server return : " << err_return << " err: " << errormsg.data());
                    } catch (const std::exception& ex) {  // LCOV_EXCL_START
                        RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                    "async send handle code -1 caught exception: " << ex.what());
                        err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;
                    }  // LCOV_EXCL_STOP
                    usr_ret = err_return;
                    try {
                        func_(usr_ret, nullptr);
                    } catch (...) {
                        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
                    }
                    seqnum = 0;
                    cancel();  // 取消定时器
                    return;    // LCOV_EXCL_STOP
                } else {
                    m_proxyTransport->Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                    RpcLogWarning(RPC_CLIENT, "ERROR: CDR message is not a reply or error message");
                    usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;
                    try {
                        func_(usr_ret, nullptr);
                    } catch (...) {
                        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
                    }
                    seqnum = 0;
                    cancel();  // 取消定时器
                    return;    // LCOV_EXCL_STOP
                }              // LCOV_EXCL_STOP
            }
        } else {
            usr_ret = vbs::rpc::ReturnMessage::CONNECTION_CLOSE;  // LCOV_EXCL_START
            try {
                func_(usr_ret, nullptr);
            } catch (...) {
                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
            }
        }
    } else if ((!executed_) && (m_proxyTransport->close_flag == true)) {
        seqnum = 0;
        m_proxyTransport->recv_lock.unlock();
        RpcLogInfo(RPC_CLIENT, "connection close and clean async wait");
        try {
            func_(vbs::rpc::ReturnMessage::CONNECTION_CLOSE, nullptr);
        } catch (...) {
            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
        }
        cancel();  // 取消定时器
        return;
    }  // LCOV_EXCL_STOP
}

RpcAsyncTaskQueue::RpcAsyncTaskQueue(ProxyTransport* in_proxy_transport)
    : stop_requested_(false),
      io_context_(new asio_io_context_impl()),
      m_proxyTransport(in_proxy_transport),
      io_thread_(nullptr),
      work_(new asio_io_context_work_impl(*io_context_)) {}

RpcAsyncTaskQueue::~RpcAsyncTaskQueue() {
    stop();
    if (work_) {
        delete work_;
        work_ = nullptr;
    }
    if (io_context_) {
        delete io_context_;
        io_context_ = nullptr;
    }
}

bool RpcAsyncTaskQueue::addTask(std::string& in_interface_name, std::string& in_operation_name, int32_t seqnum,
                                CallbackFunctionImpl func, std::chrono::nanoseconds timeout,
                                ProxyTransport* in_proxy_transport) {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    if (stop_requested_) {
        RpcLogWarning(RPC_CLIENT, "Async task not added, task queue is stopped");
        return false;  // 返回false表示添加失败
    }
    int32_t task_id = seqnum;
    auto task = std::make_shared<RpcAsyncTaskNormal>(in_interface_name, in_operation_name, func, timeout, io_context_,
                                                     task_id, in_proxy_transport);
    task_map_[task_id] = task;  // 添加到映射表
    std::lock_guard<std::mutex> lock_task(task->mutex_);
    // 确保在io_context的线程中启动任务
    task->run();
    // asio::post(*io_context_, [task]() { task->run(); });
    RpcLogDebug(RPC_CLIENT, "Added task with ID: " << task_id);
    return true;
}

bool RpcAsyncTaskQueue::addTaskUnified(std::string& in_interface_name, std::string& in_operation_name, int32_t seqnum,
                                       CallbackFunctionImpl func, std::chrono::nanoseconds timeout,
                                       ProxyTransport* in_proxy_transport) {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    if (stop_requested_) {
        RpcLogWarning(RPC_CLIENT, "Async task not added, task queue is stopped");
        return false;  // 返回false表示添加失败
    }
    int32_t task_id = seqnum;
    auto task = std::make_shared<RpcAsyncTaskUnified>(in_interface_name, in_operation_name, func, timeout, io_context_,
                                                      task_id, in_proxy_transport);
    task_map_[task_id] = task;  // 添加到映射表
    std::lock_guard<std::mutex> lock_task(task->mutex_);
    // 确保在io_context的线程中启动任务
    task->run();
    // asio::post(*io_context_, [task]() { task->run(); });
    RpcLogDebug(RPC_CLIENT, "Added task with ID: " << task_id);
    return true;
}

bool RpcAsyncTaskQueue::addTaskRtps(std::string& in_interface_name, std::string& in_operation_name, int32_t seqnum,
                                    CallbackFunctionImpl func, std::chrono::nanoseconds timeout,
                                    ProxyTransport* in_proxy_transport) {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    if (stop_requested_) {
        RpcLogWarning(RPC_CLIENT, "Async task not added, task queue is stopped");
        return false;  // 返回false表示添加失败
    }
    int32_t task_id = seqnum;
    auto task = std::make_shared<RpcAsyncTaskRtps>(in_interface_name, in_operation_name, func, timeout, io_context_,
                                                   task_id, in_proxy_transport);
    task_map_[task_id] = task;  // 添加到映射表
    std::lock_guard<std::mutex> lock_task(task->mutex_);
    // 确保在io_context的线程中启动任务
    task->run();
    // asio::post(*io_context_, [task]() { task->run(); });
    RpcLogDebug(RPC_CLIENT, "Added task with ID: " << task_id);
    return true;
}

// 通过任务ID立即执行指定任务
bool RpcAsyncTaskQueue::executeTaskImmediately(size_t taskId, int32_t rpcErrno) {
    std::lock_guard<std::mutex> lock(queue_mutex_);

    // 通过map直接查找任务
    auto it = task_map_.find(taskId);
    if (it == task_map_.end()) {
        RpcLogWarning(RPC_CLIENT, "Async task not found");
        return false;
    }

    auto task = it->second;
    {
        std::lock_guard<std::mutex> lock_task(task->mutex_);
        if (!task->isExecuted()) {
            task->execute(rpcErrno);
            RpcLogDebug(RPC_CLIENT, "client execute async task with ID: " << taskId);
        } else {
            RpcLogInfo(RPC_CLIENT, "client ignore async task with ID: " << taskId << ", which is already timout");
            task_map_.erase(it);
            return false;
        }
    }
    if (task->isExecuted()) {
        // 任务执行完成后，从map中移除
        task_map_.erase(it);
        return true;
    }

    return true;
}

void RpcAsyncTaskQueue::run() {
    // 创建新线程运行io_context
    io_thread_ = std::make_unique<std::thread>([this]() {
#if defined(__unix__)
        std::string thread_name = "RPCCAsyncTask";
        (void)pthread_setname_np(pthread_self(), thread_name.c_str());
#endif  // defined(__unix__)
        try {
            RpcLogDebug(RPC_CLIENT, "Starting io_context in dedicated thread");
            // 设置io_context的工作线程
            io_context_->run();
        } catch (const std::exception& e) {
            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "io_context run error: " + std::string(e.what()));
        }
    });
}

void RpcAsyncTaskQueue::stop() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        stop_requested_ = true;
    }
    // 取消所有任务
    std::lock_guard<std::mutex> lock(queue_mutex_);
    for (auto& pair : task_map_) {
        pair.second->cancel();  // 取消任务
    }
    task_map_.clear();    // 清空任务映射表
    io_context_->stop();  // 停止 io_context
    // 等待io_thread结束
    if (io_thread_ && io_thread_->joinable()) {
        io_thread_->join();
        io_thread_.reset();
    }
}

asio_io_context_impl* RpcAsyncTaskQueue::get_io_context() {
    return io_context_;
}

ProxyTransport::ProxyTransport()
    : serializeBuffer(),
      scdr(serializeBuffer),
      connect_flag(0),
      delete_flag(false),
      close_flag(false),
      heartbeat_flag(false),
      m_proxyMB(NULL),
      m_strategy(NULL),
      rpc_message(nullptr),
      rpc_message_size(0),
      m_lastReconnectTime(std::chrono::steady_clock::now()),
      m_currentBackoffInterval(INITIAL_INTERVAL),
      m_reconnectCount(0) {
    m_taskqueue = new RpcAsyncTaskQueue(this);
}

ProxyTransport::~ProxyTransport() {
    if (m_taskqueue != nullptr) {
        m_taskqueue->stop();
        delete m_taskqueue;
        m_taskqueue = nullptr;
    }
}

void ProxyTransport::run_task_queue() {

    m_taskqueue->run();
}

/*
* @brief 计算退避间隔时间
* @return 当前应该等待的毫秒数
* @note 退避算法
* @note 如果距离上次重连时间小于500ms，保持10ms间隔
* @note 如果距离上次重连时间大于500ms，使用指数退避算法，但限制最大值为3秒
* @note 其中cycles从1开始计算（因为前500ms保持10ms不变）
* @note 公式：interval = min(10 * 2^(cycles-1), 3000)
* @note 其中cycles从1开始计算（因为前500ms保持10ms不变）
* @note 0-500ms: 稳定阶段，所有重连间隔都是10ms
* @note 500-1000ms: 过渡阶段，仍保持10ms间隔
* @note 1000ms: 开始指数退避，间隔变为20ms
* @note 4000ms: 间隔达到1280ms
* @note 5000ms: 间隔达到2560ms
* @note 5000ms+: 间隔被限制在3000ms（最大值）
*/
std::chrono::milliseconds ProxyTransport::calculateBackoffInterval() {
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - m_lastReconnectTime);

    // 如果距离重连开始时间小于500ms，保持10ms间隔
    if (elapsed < STEADY_PHASE_DURATION) {
        return INITIAL_INTERVAL;
    }

    // 计算已经过了多少个500ms周期
    auto cycles = elapsed.count() / STEADY_PHASE_DURATION.count();

    // 使用指数退避算法，但限制最大值为3秒
    // 公式：interval = min(10 * 2^(cycles-1), 3000)
    // 其中cycles从1开始计算（因为前500ms保持10ms不变）
    if (cycles <= 1) {
        return INITIAL_INTERVAL;
    }

    // 计算指数退避间隔（使用pow并添加溢出保护）
    int64_t backoff_ms = 0;
    {
        int64_t exponent = static_cast<int64_t>(cycles) - 1;
        if (exponent <= 0) {
            backoff_ms = INITIAL_INTERVAL.count();
        } else {
            double computed =
                static_cast<double>(INITIAL_INTERVAL.count()) * std::pow(2.0, static_cast<double>(exponent));
            if (computed >= static_cast<double>(std::numeric_limits<int64_t>::max())) {
                backoff_ms = std::numeric_limits<int64_t>::max();
            } else if (computed <= 0.0) {
                backoff_ms = INITIAL_INTERVAL.count();
            } else {
                backoff_ms = static_cast<int64_t>(computed);
            }
        }
    }

    // 限制最大间隔为3秒
    if (backoff_ms > MAX_INTERVAL.count()) {
        backoff_ms = MAX_INTERVAL.count();
    }

    return std::chrono::milliseconds(backoff_ms);
}

void ProxyTransport::resetBackoffState() {
    m_lastReconnectTime = std::chrono::steady_clock::now();
    m_currentBackoffInterval = INITIAL_INTERVAL;
    m_reconnectCount = 0;
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs