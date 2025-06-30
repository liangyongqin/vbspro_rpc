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

#ifndef INCLUDE_RPC_LOG_H_
#define INCLUDE_RPC_LOG_H_

#include <sstream>
#include <elog/Log.hpp>

#define RPC_LOG_WITH_RETURN_CODE(cat, level, code, msg) \
    rpclog##level(cat, vbsutil::elog::decToHex(RPC_ERRORCODE(ExCode_t::cat, code)) << " " << msg)

#define rpclogDebug(cat, msg) RpcLogDebug_(cat, msg)
#define rpclogInfo(cat, msg) RpcLogInfo_(cat, msg)
#define rpclogWarning(cat, msg) RpcLogWarning_(cat, msg)
#define rpclogError(cat, msg) RpcLogError_(cat, msg)

#define RpcLogDebug(cat, msg) RpcLogDebug_(cat, msg)

#define RpcLogInfo(cat, msg) RpcLogInfo_(cat, msg)
#define RpcLogInfoKeyT(cat, key, msg) ELOG_EVERY_T_WITH_KEY_(cat, Info, RetCode_t::RETCODE_OK, key, msg)

#define RpcLogWarning(cat, msg) RpcLogWarning_(cat, msg)
#define RpcLogWarningKeyT(cat, key, msg) ELOG_EVERY_T_WITH_KEY_(cat, Warning, RetCode_t::RETCODE_OK, key, msg)

#define RpcLogError(...) GET_MACRO(__VA_ARGS__, RpcLogErrorWithCode, RpcLogErrorNoCode, )(__VA_ARGS__)
#define RpcLogErrorKeyT(cat, code, key, msg) ELOG_EVERY_T_WITH_KEY_(cat, Error, code, key, msg)

#define GET_MACRO(_1, _2, _3, NAME, ...) NAME
#define RpcLogErrorWithCode(cat, code, msg) RPC_LOG_WITH_RETURN_CODE(cat, Error, code, msg)
#define RpcLogErrorNoCode(cat, msg) RPC_LOG_WITH_RETURN_CODE(cat, Error, (0xffff), msg)

namespace vbs {
namespace rpc {

enum class RpcLogKind : int8_t {
    None = 0,
    Error,
    Warning,
    Info,
    Debug,
};

class RpcLog {
 public:
    static RpcLogKind RpcLogLevel;

    static void SetRpcLogLevel(RpcLogKind kind);
};

#define RpcLogError_(cat, msg)                                              \
    {                                                                       \
        using vbsutil::elog::Log;                                           \
        if (vbs::rpc::RpcLog::RpcLogLevel >= vbs::rpc::RpcLogKind::Error) { \
            std::stringstream erpc_log_ss_tmp__;                            \
            erpc_log_ss_tmp__ << msg;                                       \
            LOG_Error(cat, erpc_log_ss_tmp__.str());                        \
        }                                                                   \
    }

#define RpcLogWarning_(cat, msg)                                              \
    {                                                                         \
        using vbsutil::elog::Log;                                             \
        if (vbs::rpc::RpcLog::RpcLogLevel >= vbs::rpc::RpcLogKind::Warning) { \
            std::stringstream erpc_log_ss_tmp__;                              \
            erpc_log_ss_tmp__ << msg;                                         \
            LOG_Warn(cat, erpc_log_ss_tmp__.str());                           \
        }                                                                     \
    }

#define RpcLogInfo_(cat, msg)                                              \
    {                                                                      \
        using vbsutil::elog::Log;                                          \
        if (vbs::rpc::RpcLog::RpcLogLevel >= vbs::rpc::RpcLogKind::Info) { \
            std::stringstream erpc_log_ss_tmp__;                           \
            erpc_log_ss_tmp__ << msg;                                      \
            LOG_Info(cat, erpc_log_ss_tmp__.str());                        \
        }                                                                  \
    }

#define RpcLogDebug_(cat, msg)                                              \
    {                                                                       \
        using vbsutil::elog::Log;                                           \
        if (vbs::rpc::RpcLog::RpcLogLevel >= vbs::rpc::RpcLogKind::Debug) { \
            std::stringstream erpc_log_ss_tmp__;                            \
            erpc_log_ss_tmp__ << msg;                                       \
            LOG_Debug(cat, erpc_log_ss_tmp__.str());                        \
        }                                                                   \
    }

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_LOG_H_
