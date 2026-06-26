#include "scheduler.h"
 
#include <algorithm>
#include <climits>
#include <stdexcept>
 
using namespace std;
 
// ════════════════════════════════════════════════
//  ServerTimeline
// ════════════════════════════════════════════════
 
ServerTimeline::ServerTimeline(const ServerSpec& spec) : spec_(spec) {
    // 时间点 0：初始资源全部可用（差分起点）
    delta_[0].gpu    = spec_.gpu_count;
    delta_[0].cpu    = spec_.cpu_cores;
    delta_[0].memory = spec_.memory;
}
 
// 在时间点 t 的累计可用资源（前缀和，扫描所有 <= t 的差分事件）
ResourceSnapshot ServerTimeline::snapshotAt(long long t) const {
    ResourceSnapshot res;
    for (auto it = delta_.begin(); it != delta_.end() && it->first <= t; ++it) {
        res.gpu    += it->second.gpu;
        res.cpu    += it->second.cpu;
        res.memory += it->second.memory;
    }
    return res;
}
 
ResourceSnapshot ServerTimeline::queryMin(long long t_start, int duration) const {
    // 区间 [t_start, t_start+duration-1] 内资源的最小值
    // 只需在差分事件发生的时间点检查（事件间资源不变）
    ResourceSnapshot minRes;
    minRes.gpu    = spec_.gpu_count;
    minRes.cpu    = spec_.cpu_cores;
    minRes.memory = spec_.memory;
 
    long long t_end = t_start + duration - 1;
 
    // 找到第一个 >= t_start 的迭代器
    auto it = delta_.lower_bound(t_start);
    // 也需要 t_start 之前最后一次事件后的状态（前缀和到 t_start-1）
    ResourceSnapshot cur = snapshotAt(t_start);
 
    // cur 就是 t_start 时刻的可用资源
    minRes.gpu    = min(minRes.gpu,    cur.gpu);
    minRes.cpu    = min(minRes.cpu,    cur.cpu);
    minRes.memory = min(minRes.memory, cur.memory);
    
 
    // 遍历区间内的所有差分事件点
    for (; it != delta_.end() && it->first <= t_end; ++it) {
        cur.gpu    += it->second.gpu;
        cur.cpu    += it->second.cpu;
        cur.memory += it->second.memory;
        minRes.gpu    = min(minRes.gpu,    cur.gpu);
        minRes.cpu    = min(minRes.cpu,    cur.cpu);
        minRes.memory = min(minRes.memory, cur.memory);
    }
 
    return minRes;
}
 
void ServerTimeline::reserve(long long t_start, int duration, int gpu, int cpu, int mem) {
    // 区间开始：扣除资源
    delta_[t_start].gpu    -= gpu;
    delta_[t_start].cpu    -= cpu;
    delta_[t_start].memory -= mem;
    // 区间结束：归还资源
    long long t_end = t_start + duration;
    delta_[t_end].gpu    += gpu;
    delta_[t_end].cpu    += cpu;
    delta_[t_end].memory += mem;
}
 
void ServerTimeline::release(long long t_start, int duration, int gpu, int cpu, int mem) {
    // reserve 的逆操作（理论上不需要单独调用，时间线自动到期归还）
    reserve(t_start, duration, -gpu, -cpu, -mem);
}
 
long long ServerTimeline::findEarliestStart(long long earliest, int duration,
                                              int gpu, int cpu, int mem) const {
    // 收集所有候选时间点：earliest 本身，以及所有 >= earliest 的差分事件时间点
    // 在每个候选点检查 queryMin 是否满足需求
    vector<long long> candidates;
    candidates.push_back(earliest);
    for (auto& [t, _] : delta_) {
        if (t >= earliest) candidates.push_back(t);
    }
    sort(candidates.begin(), candidates.end());
    candidates.erase(unique(candidates.begin(), candidates.end()), candidates.end());
 
    for (long long t : candidates) {
        ResourceSnapshot avail = queryMin(t, duration);
        if (avail.gpu >= gpu && avail.cpu >= cpu && avail.memory >= mem) {
            return t;
        }
    }
    // 理论上不会到这里（输入保证可行解存在）
    return LLONG_MAX;
}
 
// ════════════════════════════════════════════════
//  FinishEvent
// ════════════════════════════════════════════════
 
bool FinishEvent::operator>(const FinishEvent& o) const {
    if (finish_time != o.finish_time) return finish_time > o.finish_time;
    if (server_id   != o.server_id)   return server_id   > o.server_id;
    return job_id > o.job_id;
}
 
// ════════════════════════════════════════════════
//  BackfillScheduler — 构造
// ════════════════════════════════════════════════
 
BackfillScheduler::BackfillScheduler(vector<ServerSpec> servers, vector<Job> jobs)
    : servers_(move(servers)), jobs_(move(jobs))
{
    // 服务器按 id 排序
    sort(servers_.begin(), servers_.end(),
         [](const ServerSpec& a, const ServerSpec& b){ return a.server_id < b.server_id; });
 
    // 任务排序：release_time ASC → weight DESC → duration ASC → job_id ASC
    sort(jobs_.begin(), jobs_.end(), [](const Job& a, const Job& b){
        if (a.release_time != b.release_time) return a.release_time < b.release_time;
        if (a.weight       != b.weight)       return a.weight       > b.weight;
        if (a.duration     != b.duration)     return a.duration     < b.duration;
        return a.job_id < b.job_id;
    });
 
    for (const auto& s : servers_) {
        machines_.emplace_back(s);
        timelines_.emplace_back(s);
    }
    for (int i = 0; i < (int)machines_.size(); ++i) {
        machine_idx_[machines_[i].getSpec().server_id] = i;
    }
 
    buildFeasible();
}
 
void BackfillScheduler::buildFeasible() {
    for (const auto& job : jobs_) {
        vector<pair<int,int>> entries;
        for (int i = 0; i < (int)machines_.size(); ++i) {
            int min_gpu = machines_[i].getMinRequiredGpu(job);
            if (machines_[i].canEverRun(job, min_gpu)) {
                entries.push_back({i, min_gpu});
            }
        }
        if (entries.empty()) throw runtime_error("Job cannot run on any server.");
        feasible_[job.job_id] = move(entries);
    }
}
 
// ════════════════════════════════════════════════
//  GPU 分配：在满足约束的前提下尽量多分（降低 E_memory）
// ════════════════════════════════════════════════
 
int BackfillScheduler::allocGpu(const Job& job, int midx, int available_gpu) const {
    const ServerSpec& spec = machines_[midx].getSpec();
    int min_gpu = machines_[midx].getMinRequiredGpu(job);
    // 最多分配到服务器上限，但不能超过 available_gpu
    int max_gpu = min(spec.gpu_count, available_gpu);
    // 找最大 u 满足 job.gpu_memory <= u * spec.gpu_memory（其实 min_gpu 已满足，越多越好）
    // 直接取 max_gpu（多分配 GPU 不会违反显存约束，只会让显存更宽松）
    return max(min_gpu, max_gpu);
}
 
// ════════════════════════════════════════════════
//  tryStartNow：Best-Fit 选服务器，立即启动
// ════════════════════════════════════════════════
 
bool BackfillScheduler::tryStartNow(const Job& job, long long t,
                                     ScheduleRecord& record, FinishEvent& event) {
    const auto& entries = feasible_.at(job.job_id);
 
    int best_midx   = -1;
    int best_gpu    = 0;
    int best_remain = INT_MAX; // 剩余 GPU 越少越好（Best-Fit）
 
    for (auto& [midx, min_gpu] : entries) {
        MachineState& m = machines_[midx];
        if (!m.canStart(job, min_gpu)) continue;
 
        int avail  = m.getRemainingGpu();
        int actual = allocGpu(job, midx, avail);
        // 再次确认（allocGpu 可能比 min_gpu 大，需重新检查）
        if (!m.canStart(job, actual)) {
            // actual > avail 不可能，但 actual 可能因为显存/cpu/mem 还是不行
            // 退回 min_gpu
            actual = min_gpu;
            if (!m.canStart(job, actual)) continue;
        }
 
        int remain = avail - actual;
        if (remain < best_remain) {
            best_remain = remain;
            best_midx   = midx;
            best_gpu    = actual;
        }
    }
 
    if (best_midx == -1) return false;
 
    auto [rec, rj] = machines_[best_midx].startJob(job, t, best_gpu);
    // 时间线也预留
    timelines_[best_midx].reserve(t, job.duration, best_gpu, job.cpu_cores, job.memory);
 
    record = rec;
    event  = FinishEvent{ rj.finish_time, rj.server_id, rj.job_id, rj };
    return true;
}
 
// ════════════════════════════════════════════════
//  computeShadow：为任务算最早可开始时间（shadow time）
// ════════════════════════════════════════════════
 
BackfillScheduler::Reservation
BackfillScheduler::computeShadow(const Job& job, long long t_now) const {
    const auto& entries = feasible_.at(job.job_id);
 
    Reservation best{ LLONG_MAX, -1, 0 };
 
    for (auto& [midx, min_gpu] : entries) {
        const ServerTimeline& tl = timelines_[midx];
        // 在该服务器上找最早开始时间
        long long earliest = tl.findEarliestStart(t_now, job.duration,
                                                    min_gpu, job.cpu_cores, job.memory);
        if (earliest < best.time) {
            best.time = earliest;
            best.midx = midx;
            best.gpu  = min_gpu;
        }
    }
    return best;
}
 
// ════════════════════════════════════════════════
//  canBackfill / doBackfill
// ════════════════════════════════════════════════
 
bool BackfillScheduler::canBackfill(const Job& candidate, long long t_now,
                                     long long shadow_time) const {
    // 条件：candidate 能在 shadow_time 之前完成（不推迟队首任务），且当前可以立即启动
    long long finish = t_now + candidate.duration;
    if (finish > shadow_time) return false;
 
    // 检查是否有服务器当前资源足够
    const auto& entries = feasible_.at(candidate.job_id);
    for (auto& [midx, min_gpu] : entries) {
        if (machines_[midx].canStart(candidate, min_gpu)) return true;
    }
    return false;
}
 
bool BackfillScheduler::doBackfill(const Job& job, long long t_now,
                                    ScheduleRecord& record, FinishEvent& event) {
    return tryStartNow(job, t_now, record, event);
}
 
// ════════════════════════════════════════════════
//  nextEventTime
// ════════════════════════════════════════════════
 
long long BackfillScheduler::nextEventTime(
    long long current_time,
    int next_arrival_idx,
    const priority_queue<FinishEvent, vector<FinishEvent>, greater<FinishEvent>>& heap) const
{
    long long next = LLONG_MAX;
    if (next_arrival_idx < (int)jobs_.size())
        next = min(next, (long long)jobs_[next_arrival_idx].release_time);
    if (!heap.empty())
        next = min(next, heap.top().finish_time);
    if (next == LLONG_MAX || next <= current_time)
        throw runtime_error("No future event.");
    return next;
}
 
// ════════════════════════════════════════════════
//  schedule()：主循环
// ════════════════════════════════════════════════
 
vector<ScheduleRecord> BackfillScheduler::schedule() {
    if (jobs_.empty()) return {};
 
    unordered_map<int, ScheduleRecord> records;
    records.reserve(jobs_.size());
 
    priority_queue<FinishEvent, vector<FinishEvent>, greater<FinishEvent>> running_heap;
 
    long long current_time  = jobs_.front().release_time;
    int       next_arr_idx  = 0; // jobs_ 中下一个未到达任务的下标
 
    while ((int)records.size() < (int)jobs_.size()) {
 
        // ── 1. 释放已完成任务 ──────────────────────
        while (!running_heap.empty() && running_heap.top().finish_time <= current_time) {
            FinishEvent ev = running_heap.top(); running_heap.pop();
            int midx = machine_idx_.at(ev.server_id);
            machines_[midx].releaseJob(ev.running_job);
            // 注意：时间线的资源归还已通过差分自动处理，无需额外操作
        }
 
        // ── 2. 将已到达的任务加入等待列表 ──────────
        while (next_arr_idx < (int)jobs_.size() &&
               jobs_[next_arr_idx].release_time <= current_time) {
            waiting_.push_back(jobs_[next_arr_idx]);
            ++next_arr_idx;
        }
 
        // ── 3. 按优先级顺序尝试启动等待任务 ─────────
        //  3a. 先扫描一遍，尝试直接启动所有能启动的任务
        {
            vector<Job> still_waiting;
            for (const Job& job : waiting_) {
                ScheduleRecord rec;
                FinishEvent    ev;
                if (tryStartNow(job, current_time, rec, ev)) {
                    records[job.job_id] = rec;
                    running_heap.push(ev);
                } else {
                    still_waiting.push_back(job);
                }
            }
            waiting_ = move(still_waiting);
        }
 
        if ((int)records.size() == (int)jobs_.size()) break;
 
        // ── 3b. 对 waiting_ 中优先级最高的阻塞任务做 Backfilling ──
        if (!waiting_.empty()) {
            // 队首是优先级最高的阻塞任务（waiting_ 已按优先级排序）
            const Job& head = waiting_.front();
            Reservation shadow = computeShadow(head, current_time);
 
            // 尝试对队首之后的任务做回填（跳过队首本身）
            vector<Job> still_waiting2;
            still_waiting2.push_back(head); // 队首先保留
            for (int i = 1; i < (int)waiting_.size(); ++i) {
                const Job& candidate = waiting_[i];
                ScheduleRecord rec;
                FinishEvent    ev;
                if (shadow.time != LLONG_MAX &&
                    canBackfill(candidate, current_time, shadow.time) &&
                    doBackfill(candidate, current_time, rec, ev)) {
                    records[candidate.job_id] = rec;
                    running_heap.push(ev);
                } else {
                    still_waiting2.push_back(candidate);
                }
            }
            waiting_ = move(still_waiting2);
        }
 
        if ((int)records.size() == (int)jobs_.size()) break;
 
        // ── 4. 推进时间 ───────────────────────────
        current_time = nextEventTime(current_time, next_arr_idx, running_heap);
    }
 
    // 按 job_id 顺序输出
    vector<ScheduleRecord> result;
    result.reserve(jobs_.size());
    for (int id = 1; id <= (int)jobs_.size(); ++id) {
        result.push_back(records.at(id));
    }
    return result;
}