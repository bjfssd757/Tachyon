#include "Tachyon/Tachyon.hpp"

namespace Tachyon
{

uint32_t Tachyon::submit(Task task) {
    task.id = m_last_id++;
    m_queue.push(std::move(task));
    return m_last_id - 1;
}

void Tachyon::cancel(uint32_t id) {
    m_canceled_ids.insert(id);
}

void Tachyon::tick(double delta) {
    m_clock += delta;

    while (!m_queue.empty() && m_queue.top().execute_at <= m_clock.now()) {
        Task next = std::move(const_cast<Task&>(m_queue.top()));
        m_queue.pop();

        if (m_canceled_ids.count(next.id)) {
            m_canceled_ids.erase(next.id);
            continue;
        }

        if (next.function) {
            next.function();
        }
    }
}

}