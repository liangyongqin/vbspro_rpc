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

#include <iostream>
#include <sstream>
#include <cstdint>
#include <asio.hpp>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include "ThreadPoolStrategy.h"

namespace vbs {
namespace rpc {
namespace strategy {

class ThreadPoolStrategyImpl {
 public:
    ThreadPoolStrategyImpl(const uint32_t threadCount) : m_pool(threadCount) {}

    virtual ~ThreadPoolStrategyImpl() {}

    void schedule(const std::function<void()> callback) { asio::post(m_pool, callback); }

    void wait() { m_pool.join(); }

 private:
    asio::thread_pool m_pool;
};

ThreadPoolStrategy::ThreadPoolStrategy(const uint32_t threadCount) : m_impl(nullptr) {
    m_impl = new ThreadPoolStrategyImpl(threadCount);
}

ThreadPoolStrategy::~ThreadPoolStrategy() {
    if (m_impl != NULL) {
        delete m_impl;
    }
}

void ThreadPoolStrategy::schedule(const std::function<void()> callback) {
    m_impl->schedule(callback);
}

void ThreadPoolStrategy::wait() {
    m_impl->wait();
}

}  // namespace strategy
}  // namespace rpc
}  // namespace vbs
