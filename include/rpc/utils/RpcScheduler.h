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

#ifndef INCLUDE_RPC_SCHEDULER_H_
#define INCLUDE_RPC_SCHEDULER_H_

#include <cstdint>
#include "../rpc_dll.h"

namespace vbs {
namespace rpc {

class RpcTimerManager;

using task_callback = std::function<void()>;

class RPC_DllAPI RpcScheduler {
 public:
    RpcScheduler();

    virtual ~RpcScheduler();

    void run();

    void stop();

    int32_t cancel(uint32_t timer_id);

    int32_t reset(uint32_t timer_id);

    uint32_t schedule(task_callback task, uint32_t interval);

    uint32_t schedule(task_callback task, uint32_t interval, int32_t times, bool exponential);

 private:
    RpcTimerManager* m_timer_manager;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SCHEDULER_H_
