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

#include <utils/RpcDataType.hpp>
#include <utils/Messages.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/RpcLog.h>

namespace vbs {
namespace rpc {

RpcHeader::RpcHeader() : magic_num(0), msg_type(0), sn(0), body_len(0) {}

RpcHeader::RpcHeader(uint32_t magic_num, int32_t msg_type, uint32_t sn, uint32_t body_len)
    : magic_num(magic_num), msg_type(msg_type), sn(sn), body_len(body_len) {}

RpcHeader::~RpcHeader() {}

void RpcHeader::serialize(vbsutil::ecdr::Cdr& cdr) {
    uint32_t reserve = 0;

    cdr << magic_num;
    cdr << msg_type;
    cdr << sn;
    cdr << body_len;

    for (int i = 0; i < 4; i++) {
        cdr << reserve;
    }
}

void RpcHeader::deserialize(vbsutil::ecdr::Cdr& cdr) {
    cdr >> magic_num;
    cdr >> msg_type;
    cdr >> sn;
    cdr >> body_len;
    cdr.jump(16);
}

RpcTrailer::RpcTrailer() : status(0), magic_num(0) {}

RpcTrailer::RpcTrailer(int32_t status, uint32_t magic_num) : status(status), magic_num(magic_num) {}

RpcTrailer::~RpcTrailer() {}

void RpcTrailer::serialize(vbsutil::ecdr::Cdr& cdr) {
    cdr << status;
    cdr << magic_num;
}

RpcMessageType::RpcMessageType() {}

RpcMessageType::~RpcMessageType() {}

void RpcMessageType::reset_all_member() {}

}  // namespace rpc
}  // namespace vbs
