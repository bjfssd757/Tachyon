#include "Tachyon/scheduler.hpp"
#include <chrono>
#include <mutex>
#include <oneapi/tbb/info.h>
#include <oneapi/tbb/parallel_for.h>
#include <oneapi/tbb/task.h>
#include <oneapi/tbb/task_arena.h>
#include <thread>
#include <gtest/gtest.h>


namespace Tachyon
{

Scheduler::Scheduler(int max_tasks) : m_nextId(1), m_stop(false)
{
    m_cores = tbb::info::core_types();

    tbb::core_type_id e_core_id = m_cores.front();
    tbb::core_type_id p_core_id = m_cores.back();

    tbb::task_arena::constraints high_constraints;
    high_constraints.max_concurrency    = max_tasks;
    high_constraints.core_type          = p_core_id;
    
    m_highLoadTaskArena.initialize(high_constraints, 1, tbb::task_arena::priority::high);

    tbb::task_arena::constraints low_constraints;
    low_constraints.max_concurrency     = max_tasks;
    low_constraints.core_type           = e_core_id;

    m_lowLoadTaskArena.initialize(low_constraints, 1, tbb::task_arena::priority::low);

    tbb::task_arena::constraints medium_constraints;
    medium_constraints.max_concurrency  = max_tasks;
    medium_constraints.core_type        = e_core_id;

    m_mediumLoadTaskArena.initialize(medium_constraints);

    m_managerThread = std::thread(&Scheduler::managerLoop, this);
}

Scheduler::~Scheduler()
{
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_stop = true;
    }
    m_cv.notify_all();
    if (m_managerThread.joinable())
    {
        m_managerThread.join();
    }
}

size_t Scheduler::getTasksCount() const { return m_tasks.size(); }

uint64_t Scheduler::impl_schedule(
    std::move_only_function<void()> task,
    Priority priority,
    std::string_view group,
    ExecutionPolicyOptions policy,
    TaskOptions taskOptions
)
{
    uint64_t id;
    TimePoint executeAt = Clock::now() + taskOptions.startAfterMs;

    TaskFunc func = [task = std::move(task)]() mutable
    {
        task();
    };

    Task t(std::move(func), group, policy, priority, taskOptions.sleepMs, taskOptions.repeatCount);

    {
        std::lock_guard<std::mutex> lock(m_mutex);
        id = m_nextId++;
        
        m_timeline.insert({executeAt, id});
        m_tasks.insert({id, std::move(t)});
        
        if (!m_taskGroups.contains(group))
        {
            m_taskGroups.try_emplace(group);
        }
    }

    m_cv.notify_one();
    return id;
}

void Scheduler::cancel(std::string_view group_name)
{
    auto it = m_taskGroups.find(group_name);
    while (it != m_taskGroups.end())
    {
        it->second.cancel();
        ++it;
    }
}

void Scheduler::clear()
{
    m_tasks.clear();
    m_timeline.clear();
    m_taskGroups.clear();
}

void Scheduler::managerLoop()
{
    while(true)
    {
        std::unique_lock<std::mutex> lock(m_mutex);

        while (m_timeline.empty() && !m_stop)
        {
            m_cv.wait(lock);
        }

        if (m_stop) return;

        auto now = Clock::now();
        auto nextEventIt = m_timeline.begin();

        if (nextEventIt->first <= now)
        {
            uint64_t id = nextEventIt->second;
            auto taskIt = m_tasks.find(id);

            if (taskIt != m_tasks.end())
            {
                Task readyTask = std::move(taskIt->second);
                m_tasks.erase(taskIt);
                m_timeline.erase(nextEventIt);

                handleTask(std::move(readyTask));
            }
        }
        else
        {
            m_cv.wait_until(lock, nextEventIt->first);
        }
    }
}

void Scheduler::handleTask(Task task)
{
    auto [it, inserted] = m_taskGroups.try_emplace(task.getGroupName());
    auto& group = it->second;

    tbb::task_arena* arena = nullptr;
    
    auto policy = task.getPolicy();
    auto priority = task.getPriority();

    auto sharedTask = std::make_shared<Task>(std::move(task));

    switch (policy.policy)
    {
        default:
        case ExecutionPolicy::Async:
        {
            if (priority == Priority::High) arena = &m_highLoadTaskArena;
            else if (priority == Priority::Medium) arena = &m_mediumLoadTaskArena;
            else arena = &m_lowLoadTaskArena;

            dispatchAsync(arena, sharedTask, group);
            break;
        }

        case ExecutionPolicy::Deadline:
        {
            if (priority == Priority::High) arena = &m_highLoadTaskArena;
            else if (priority == Priority::Medium) arena = &m_mediumLoadTaskArena;
            else arena = &m_lowLoadTaskArena;

            dispatchWithDeadline(arena, sharedTask, group, policy.deadline);
            break;
        }

        case ExecutionPolicy::Affinity:
        {
            if (priority == Priority::High) arena = &m_highLoadTaskArena;
            else if (priority == Priority::Medium) arena = &m_mediumLoadTaskArena;
            else arena = &m_lowLoadTaskArena;

            int affinity_id = policy.affinityId;

            dispatchToSpecificThread(arena, sharedTask, group, affinity_id);
            break;
        }

        case ExecutionPolicy::NUMA:
        {
            auto numaArena = std::make_shared<tbb::task_arena>(
                tbb::task_arena::constraints().set_numa_id(policy.numaNodeId)
            );

            dispatchToNumaNode(numaArena, sharedTask);
            break;
        }

        case ExecutionPolicy::LowPower:
        {
            auto saveArena = std::make_shared<tbb::task_arena>(
                tbb::task_arena::constraints()
                    .set_max_concurrency(2)
                    .set_core_type(m_cores.front())
            );

            dispatchLowPower(saveArena, sharedTask);
            break;
        }
    }
}

void Scheduler::dispatchSync(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group)
{
    arena->execute([sharedTask, &group, this]() {
        size_t totalRepeats = sharedTask->repeatCount;

        for (size_t i = 0; i < totalRepeats; i++)
        {
            group.run([sharedTask, this]() {
                sharedTask->execute();
            });
            group.wait();

            if (i < totalRepeats - 1 && sharedTask->sleepMs > std::chrono::milliseconds(0))
                std::this_thread::sleep_for(sharedTask->sleepMs);
        }
    });
}

void Scheduler::dispatchWithDeadline(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group, std::chrono::milliseconds timeout)
{
    auto ctx = std::make_shared<tbb::task_group_context>();
    auto tg = std::make_shared<tbb::task_group>(*ctx);

    arena->enqueue([sharedTask, tg, ctx, timeout, this]() {

        tg->run([sharedTask, this]() {
            sharedTask->execute();

            if (sharedTask->isTaskNeedRepeating()) {
                this->impl_schedule(
                    std::move(sharedTask->func),
                    sharedTask->getPriority(),
                    sharedTask->getGroupName(),
                    sharedTask->getPolicy(),
                    TaskOptions { .startAfterMs = sharedTask->sleepMs, .repeatCount = sharedTask->repeatCount - 1 }
                );
            }
        });

        std::thread watchdog([ctx, tg, timeout]() {
            std::this_thread::sleep_for(timeout);
            ctx->cancel_group_execution();
        });

        tg->wait();

        if (watchdog.joinable()) {
            watchdog.join();
        }
    });
}

void Scheduler::dispatchToSpecificThread(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group, int affinity_id)
{
    arena->enqueue([sharedTask, affinity_id, &group, this]() {
        if (tbb::this_task_arena::current_thread_index() == affinity_id) {
            sharedTask->execute();

            if (sharedTask->isTaskNeedRepeating()) {
                this->impl_schedule(
                    std::move(sharedTask->func),
                    sharedTask->getPriority(),
                    sharedTask->getGroupName(),
                    sharedTask->getPolicy(),
                    TaskOptions { .startAfterMs = sharedTask->sleepMs, .repeatCount = sharedTask->repeatCount - 1 }
                );
            }
        }
        else
        {
            group.run([sharedTask, affinity_id, this]() {
                if (tbb::this_task_arena::current_thread_index() == affinity_id)
                    sharedTask->execute();
                else
                {
                    std::this_thread::yield();
                    sharedTask->execute();
                }

                if (sharedTask->isTaskNeedRepeating()) {
                    this->impl_schedule(
                        std::move(sharedTask->func),
                        sharedTask->getPriority(),
                        sharedTask->getGroupName(),
                        sharedTask->getPolicy(),
                        TaskOptions { .startAfterMs = sharedTask->sleepMs, .repeatCount = sharedTask->repeatCount - 1 }
                    );
                }
            });
        }
    });
}

void Scheduler::dispatchToNumaNode(std::shared_ptr<tbb::task_arena> arena, std::shared_ptr<Task> sharedTask)
{
    auto localGroup = std::make_shared<tbb::task_group>();

    arena->enqueue([sharedTask, arena, localGroup, this]() {
        localGroup->run([sharedTask, this]() {
            sharedTask->execute();

            if (sharedTask->isTaskNeedRepeating()) {
                this->impl_schedule(
                    std::move(sharedTask->func),
                    sharedTask->getPriority(),
                    sharedTask->getGroupName(),
                    sharedTask->getPolicy(),
                    TaskOptions { .startAfterMs = sharedTask->sleepMs, .repeatCount = sharedTask->repeatCount - 1 }
                );
            }
        });

        localGroup->wait();
    });
}

void Scheduler::dispatchLowPower(std::shared_ptr<tbb::task_arena> arena, std::shared_ptr<Task> sharedTask)
{
    auto localGroup = std::make_shared<tbb::task_group>();

    arena->enqueue([sharedTask, arena, localGroup, this]() {
        localGroup->run([sharedTask, this]() {
            sharedTask->execute();

            if (sharedTask->isTaskNeedRepeating()) {
                this->impl_schedule(
                    std::move(sharedTask->func),
                    sharedTask->getPriority(),
                    sharedTask->getGroupName(),
                    sharedTask->getPolicy(),
                    TaskOptions { .startAfterMs = sharedTask->sleepMs, .repeatCount = sharedTask->repeatCount - 1 }
                );
            }
        });

        localGroup->wait();
    });
}

void Scheduler::dispatchAsync(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group)
{
    arena->enqueue([sharedTask, &group, this]() {
        group.run([sharedTask, this]() {
            sharedTask->execute();

            if (sharedTask->isTaskNeedRepeating()) {
                this->impl_schedule(
                    std::move(sharedTask->func),
                    sharedTask->getPriority(),
                    sharedTask->getGroupName(),
                    sharedTask->getPolicy(),
                    TaskOptions { .startAfterMs = sharedTask->sleepMs, .repeatCount = sharedTask->repeatCount - 1 }
                );
            }
        });
    });
}

}