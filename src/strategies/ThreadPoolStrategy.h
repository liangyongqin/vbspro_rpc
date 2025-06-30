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

#ifndef INCLUDE_RPC_STRATEGIES_THREADPOOLSTRATEGY_H_
#define INCLUDE_RPC_STRATEGIES_THREADPOOLSTRATEGY_H_

#include <cstdint>
#include <functional>

#define ERPC_MIN_THREADS_DEFAULT 5

namespace vbs {
namespace rpc {
namespace strategy {

class ThreadPoolStrategyImpl;

class ThreadPoolStrategy {
 public:
    explicit ThreadPoolStrategy(uint32_t threadCount = ERPC_MIN_THREADS_DEFAULT);

    virtual ~ThreadPoolStrategy();

    void schedule(const std::function<void()> callback);

    void wait();

 private:
    ThreadPoolStrategyImpl* m_impl;
};

}  // namespace strategy
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_STRATEGIES_THREADPOOLSTRATEGY_H_
