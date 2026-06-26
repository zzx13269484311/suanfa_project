#include "scheduler.h"

#include <algorithm>
#include <cmath>
#include <stdexcept>
#include <string>

using namespace std;
using namespace std::chrono;

// ════════════════════════════════════════════════
//  ServerTimeline
// ════════════════════════════════════════════════

ServerTimeline::ServerTimeline(const ServerSpec& spec) : spec_(spec) { clear(); }

void ServerTimeline::clear() {
    delta_.clear();
    delta_[0].gpu = spec_.gpu_count;
    delta_[0].cpu = spec_.cpu_cores;
    delta_[0].memory = spec_.memory;
}

ResourceSnapshot ServerTimeline::snapshotAt(long long t) const {
    ResourceSnapshot res;
    for (auto it = delta_.begin(); it != delta_.end() && it->first <= t; ++it) {
        res.gpu += it->second.gpu;
        res.cpu += it->second.cpu;
        res.memory += it->second.memory;
    }
    return res;
}

ResourceSnapshot ServerTimeline::queryMin(long long t_start, int duration) const {
    ResourceSnapshot minRes{spec_.gpu_count, spec_.cpu_cores, spec_.memory};
    long long t_end = t_start + duration - 1;
    ResourceSnapshot cur = snapshotAt(t_start);
    minRes.gpu = min(minRes.gpu, cur.gpu);
    minRes.cpu = min(minRes.cpu, cur.cpu);
    minRes.memory = min(minRes.memory, cur.memory);
    for (auto it = delta_.lower_bound(t_start); it != delta_.end() && it->first <= t_end; ++it) {
        cur.gpu += it->second.gpu;
        cur.cpu += it->second.cpu;
        cur.memory += it->second.memory;
        minRes.gpu = min(minRes.gpu, cur.gpu);
        minRes.cpu = min(minRes.cpu, cur.cpu);
        minRes.memory = min(minRes.memory, cur.memory);
    }
    return minRes;
}

void ServerTimeline::reserve(long long t_start, int duration, int gpu, int cpu, int mem) {
    delta_[t_start].gpu -= gpu;
    delta_[t_start].cpu -= cpu;
    delta_[t_start].memory -= mem;
    long long t_end = t_start + duration;
    delta_[t_end].gpu += gpu;
    delta_[t_end].cpu += cpu;
    delta_[t_end].memory += mem;
}

void ServerTimeline::unreserve(long long t_start, int duration, int gpu, int cpu, int mem) {
    reserve(t_start, duration, -gpu, -cpu, -mem);
}

long long ServerTimeline::findEarliestStart(long long earliest, int duration,
                                            int gpu, int cpu, int mem) const {
    vector<long long> candidates;
    candidates.push_back(earliest);
    for (const auto& [t, _] : delta_) {
        if (t >= earliest) candidates.push_back(t);
    }
    sort(candidates.begin(), candidates.end());
    candidates.erase(unique(candidates.begin(), candidates.end()), candidates.end());
    for (long long t : candidates) {
        ResourceSnapshot avail = queryMin(t, duration);
        if (avail.gpu >= gpu && avail.cpu >= cpu && avail.memory >= mem) return t;
    }
    return LLONG_MAX;
}

// ════════════════════════════════════════════════
//  ScheduleMetrics / evaluateSchedule
// ════════════════════════════════════════════════

double ScheduleMetrics::combinedScore() const {
    constexpr double W_WAIT = 1.0 / 7.1e9;
    constexpr double W_MEM  = 1.0 / 10000.0;
    constexpr double W_FIN  = 1.0 / 300000.0;
    return E_wait * W_WAIT + E_memory * W_MEM + E_finish * W_FIN;
}

ScheduleMetrics evaluateSchedule(
    const vector<ServerSpec>& servers,
    const vector<Job>& jobs,
    const unordered_map<int, ScheduleRecord>& schedule) {
    ScheduleMetrics result;
    const int N = (int)jobs.size();
    if ((int)schedule.size() != N) return result;

    map<int, ServerSpec> server_map;
    for (const auto& s : servers) server_map[s.server_id] = s;
    map<int, Job> job_map;
    for (const auto& j : jobs) job_map[j.job_id] = j;

    long long H = 0;
    vector<tuple<long long, string, int>> events;

    for (const auto& j : jobs) {
        if (!schedule.count(j.job_id)) return result;
        const ScheduleRecord& rec = schedule.at(j.job_id);
        const Job& in = job_map[j.job_id];
        if (!server_map.count(rec.server_id)) return result;
        const ServerSpec& srv = server_map[rec.server_id];

        if (rec.start_time < in.release_time) return result;
        if (rec.finish_time != rec.start_time + in.duration) return result;
        if (rec.gpu_used < in.min_gpu) return result;
        if (rec.gpu_used > srv.gpu_count) return result;
        if (in.gpu_memory > rec.gpu_used * srv.gpu_memory) return result;
        if (in.cpu_cores > srv.cpu_cores) return result;
        if (in.memory > srv.memory) return result;

        result.E_wait += (long long)in.weight * (rec.start_time - in.release_time);
        H = max(H, rec.finish_time);
        events.emplace_back(rec.start_time, "START", j.job_id);
        events.emplace_back(rec.finish_time, "END", j.job_id);
    }

    if (H == 0) {
        result.valid = true;
        return result;
    }

    sort(events.begin(), events.end());
    map<int, vector<int>> running_on_server;
    long long E_memory_sum = 0;
    long long current_time = get<0>(events[0]);
    size_t idx = 0;

    while (idx < events.size()) {
        long long next_time = get<0>(events[idx]);
        if (next_time > current_time) {
            for (const auto& [sid, srv] : server_map) {
                long long total_v = 0, total_c = 0, total_m = 0;
                for (int jid : running_on_server[sid]) {
                    const Job& in = job_map[jid];
                    total_v += in.gpu_memory;
                    total_c += in.cpu_cores;
                    total_m += in.memory;
                }
                if (total_c > srv.cpu_cores) return result;
                if (total_m > srv.memory) return result;
                long long free_mem = (long long)srv.gpu_count * srv.gpu_memory - total_v;
                if (free_mem < 0) return result;
                E_memory_sum += free_mem * (next_time - current_time);
            }
        }
        current_time = next_time;
        while (idx < events.size() && get<0>(events[idx]) == current_time) {
            const string& type = get<1>(events[idx]);
            int jid = get<2>(events[idx]);
            int sid = schedule.at(jid).server_id;
            if (type == "START") running_on_server[sid].push_back(jid);
            else {
                auto& v = running_on_server[sid];
                v.erase(remove(v.begin(), v.end(), jid), v.end());
            }
            ++idx;
        }
    }

    result.E_finish = H;
    result.E_memory = (double)E_memory_sum / H;
    result.valid = true;
    return result;
}

// ════════════════════════════════════════════════
//  FinishEvent
// ════════════════════════════════════════════════

bool FinishEvent::operator>(const FinishEvent& o) const {
    if (finish_time != o.finish_time) return finish_time > o.finish_time;
    if (server_id != o.server_id) return server_id > o.server_id;
    return job_id > o.job_id;
}

// ════════════════════════════════════════════════
//  BackfillScheduler
// ════════════════════════════════════════════════

double BackfillScheduler::dynamicScore(const Job& job, long long t) {
    return (double)job.weight * (t - job.release_time + 1) / job.duration;
}

BackfillScheduler::BackfillScheduler(vector<ServerSpec> servers, vector<Job> jobs)
    : servers_(move(servers)) {
    sort(servers_.begin(), servers_.end(),
         [](const ServerSpec& a, const ServerSpec& b) { return a.server_id < b.server_id; });
    jobs_by_arrival_ = move(jobs);
    sort(jobs_by_arrival_.begin(), jobs_by_arrival_.end(),
         [](const Job& a, const Job& b) { return a.release_time < b.release_time; });
    for (const auto& s : servers_) {
        machines_.emplace_back(s);
        timelines_.emplace_back(s);
    }
    for (int i = 0; i < (int)machines_.size(); ++i)
        machine_idx_[machines_[i].getSpec().server_id] = i;
    buildFeasible();
}

void BackfillScheduler::buildFeasible() {
    for (const auto& job : jobs_by_arrival_) {
        vector<pair<int, int>> entries;
        for (int i = 0; i < (int)machines_.size(); ++i) {
            int min_gpu = machines_[i].getMinRequiredGpu(job);
            if (machines_[i].canEverRun(job, min_gpu)) entries.push_back({i, min_gpu});
        }
        if (entries.empty()) throw runtime_error("Job cannot run on any server.");
        feasible_[job.job_id] = move(entries);
    }
}

void BackfillScheduler::sortWaiting(long long t) {
    sort(waiting_.begin(), waiting_.end(), [&](const Job& a, const Job& b) {
        double sa = dynamicScore(a, t), sb = dynamicScore(b, t);
        if (sa != sb) return sa > sb;
        return a.job_id < b.job_id;
    });
}

void BackfillScheduler::removeFromWaiting(int job_id) {
    waiting_.erase(remove_if(waiting_.begin(), waiting_.end(),
                             [job_id](const Job& j) { return j.job_id == job_id; }),
                   waiting_.end());
}

bool BackfillScheduler::tryStartNow(const Job& job, long long t,
                                    ScheduleRecord& record, FinishEvent& event) {
    int best_midx = -1, best_gpu = 0;
    long long best_finish = LLONG_MAX;
    int best_remain = INT_MAX;

    auto fit = feasible_.find(job.job_id);
    if (fit == feasible_.end()) {
        throw std::runtime_error("tryStartNow: no feasible entries for job " + std::to_string(job.job_id));
    }
    for (const auto& [midx, min_gpu] : fit->second) {
        if (!machines_[midx].canStart(job, min_gpu)) continue;
        long long finish = t + job.duration;
        int remain = machines_[midx].getRemainingGpu() - min_gpu;
        if (finish < best_finish || (finish == best_finish && remain < best_remain)) {
            best_finish = finish;
            best_remain = remain;
            best_midx = midx;
            best_gpu = min_gpu;
        }
    }
    if (best_midx == -1) return false;

    auto [rec, rj] = machines_[best_midx].startJob(job, t, best_gpu);
    timelines_[best_midx].reserve(t, job.duration, best_gpu, job.cpu_cores, job.memory);
    record = rec;
    event = FinishEvent{rj.finish_time, rj.server_id, rj.job_id, rj};
    return true;
}

BackfillScheduler::Reservation
BackfillScheduler::computeShadow(const Job& job, long long t_now) const {
    Reservation best;
    long long earliest = max(t_now, (long long)job.release_time);
    auto fit = feasible_.find(job.job_id);
    if (fit == feasible_.end()) {
        return best;
    }
    for (const auto& [midx, min_gpu] : fit->second) {
        long long est = timelines_[midx].findEarliestStart(
            earliest, job.duration, min_gpu, job.cpu_cores, job.memory);
        if (est < best.time) best = {est, midx, min_gpu};
        else if (est == best.time && est != LLONG_MAX) {
            int remain = timelines_[midx].getSpec().gpu_count - min_gpu;
            int best_remain = timelines_[best.midx].getSpec().gpu_count - best.gpu;
            if (remain < best_remain) best = {est, midx, min_gpu};
        }
    }
    return best;
}

bool BackfillScheduler::canBackfill(const Job& candidate, long long t_now, long long shadow_time) const {
    if (t_now + candidate.duration > shadow_time) return false;
    auto fit = feasible_.find(candidate.job_id);
    if (fit == feasible_.end()) return false;
    for (const auto& [midx, min_gpu] : fit->second) {
        if (machines_[midx].canStart(candidate, min_gpu)) return true;
    }
    return false;
}

void BackfillScheduler::tryStartAllPossible(
    long long t, unordered_map<int, ScheduleRecord>& records,
    priority_queue<FinishEvent, vector<FinishEvent>, greater<FinishEvent>>& heap) {
    bool progress = true;
    while (progress) {
        progress = false;
        sortWaiting(t);
        vector<Job> still;
        for (const Job& job : waiting_) {
            ScheduleRecord rec;
            FinishEvent ev;
            if (tryStartNow(job, t, rec, ev)) {
                records[job.job_id] = rec;
                heap.push(ev);
                progress = true;
            } else still.push_back(job);
        }
        waiting_ = move(still);
    }
}

void BackfillScheduler::tryBackfill(
    long long t, unordered_map<int, ScheduleRecord>& records,
    priority_queue<FinishEvent, vector<FinishEvent>, greater<FinishEvent>>& heap) {
    bool outer = true;
    while (outer && !waiting_.empty()) {
        outer = false;
        sortWaiting(t);
        const Job& head = waiting_.front();
        Reservation shadow_before = computeShadow(head, t);
        if (shadow_before.time == LLONG_MAX) break;

        for (size_t i = 1; i < waiting_.size(); ++i) {
            const Job& cand = waiting_[i];
            if (!canBackfill(cand, t, shadow_before.time)) continue;

            ScheduleRecord rec;
            FinishEvent ev;
            if (!tryStartNow(cand, t, rec, ev)) continue;

            Reservation shadow_after = computeShadow(head, t);
            if (shadow_after.time > shadow_before.time) {
                auto it = machine_idx_.find(ev.server_id);
                if (it == machine_idx_.end()) {
                    continue;
                }
                int midx = it->second;
                machines_[midx].releaseJob(ev.running_job);
                timelines_[midx].unreserve(t, cand.duration, rec.gpu_used,
                                            cand.cpu_cores, cand.memory);
                continue;
            }

            records[cand.job_id] = rec;
            heap.push(ev);
            removeFromWaiting(cand.job_id);
            outer = true;
            break;
        }
    }
}

long long BackfillScheduler::nextEventTime(
    long long current_time, int next_arrival_idx,
    const priority_queue<FinishEvent, vector<FinishEvent>, greater<FinishEvent>>& heap) const {
    long long next = LLONG_MAX;
    if (next_arrival_idx < (int)jobs_by_arrival_.size())
        next = min(next, (long long)jobs_by_arrival_[next_arrival_idx].release_time);
    if (!heap.empty()) next = min(next, heap.top().finish_time);
    if (next == LLONG_MAX || next <= current_time) throw runtime_error("No future event.");
    return next;
}

unordered_map<int, ScheduleRecord> BackfillScheduler::schedule() {
    unordered_map<int, ScheduleRecord> records;
    if (jobs_by_arrival_.empty()) return records;

    priority_queue<FinishEvent, vector<FinishEvent>, greater<FinishEvent>> heap;
    long long current_time = jobs_by_arrival_.front().release_time;
    int next_arr = 0;

    while ((int)records.size() < (int)jobs_by_arrival_.size()) {
        while (!heap.empty() && heap.top().finish_time <= current_time) {
            FinishEvent ev = heap.top(); heap.pop();
            auto it = machine_idx_.find(ev.server_id);
            if (it == machine_idx_.end()) {
                throw std::runtime_error("BackfillScheduler::schedule: unknown server_id " + std::to_string(ev.server_id));
            }
            machines_[it->second].releaseJob(ev.running_job);
        }
        while (next_arr < (int)jobs_by_arrival_.size() &&
               jobs_by_arrival_[next_arr].release_time <= current_time)
            waiting_.push_back(jobs_by_arrival_[next_arr++]);

        tryStartAllPossible(current_time, records, heap);
        if ((int)records.size() == (int)jobs_by_arrival_.size()) break;

        tryBackfill(current_time, records, heap);
        if ((int)records.size() == (int)jobs_by_arrival_.size()) break;

        current_time = nextEventTime(current_time, next_arr, heap);
    }
    return records;
}

// ════════════════════════════════════════════════
//  LNSOptimizer
// ════════════════════════════════════════════════

int LNSOptimizer::minRequiredGpu(int midx, const Job& job) const {
    const ServerSpec& s = timelines_[midx].getSpec();
    int for_mem = (job.gpu_memory + s.gpu_memory - 1) / s.gpu_memory;
    return max(job.min_gpu, for_mem);
}

void LNSOptimizer::buildFeasible() {
    for (const auto& job : jobs_) {
        vector<pair<int, int>> entries;
        for (int i = 0; i < (int)timelines_.size(); ++i) {
            int g = minRequiredGpu(i, job);
            const ServerSpec& s = timelines_[i].getSpec();
            if (g <= s.gpu_count && job.gpu_memory <= g * s.gpu_memory &&
                job.cpu_cores <= s.cpu_cores && job.memory <= s.memory)
                entries.push_back({i, g});
        }
        feasible_[job.job_id] = move(entries);
    }
}

LNSOptimizer::LNSOptimizer(vector<ServerSpec> servers, vector<Job> jobs,
                           unordered_map<int, ScheduleRecord> initial)
    : servers_(move(servers)), jobs_(move(jobs)), current_(move(initial)), rng_(12345) {
    sort(servers_.begin(), servers_.end(),
         [](const ServerSpec& a, const ServerSpec& b) { return a.server_id < b.server_id; });
    for (const auto& s : servers_) {
        timelines_.emplace_back(s);
        machine_idx_[s.server_id] = (int)timelines_.size() - 1;
    }
    for (const auto& j : jobs_) job_map_[j.job_id] = j;
    buildFeasible();
    rebuildTimelines();
    best_metrics_ = evaluateSchedule(servers_, jobs_, current_);
}

void LNSOptimizer::rebuildTimelines() {
    for (auto& tl : timelines_) tl.clear();
    for (const auto& [jid, rec] : current_) {
        const Job& job = job_map_.at(jid);
        auto it = machine_idx_.find(rec.server_id);
        if (it == machine_idx_.end()) {
            throw std::runtime_error("LNSOptimizer::rebuildTimelines: unknown server_id " + std::to_string(rec.server_id));
        }
        int midx = it->second;
        timelines_[midx].reserve(rec.start_time, job.duration, rec.gpu_used,
                                 job.cpu_cores, job.memory);
    }
}

ScheduleRecord LNSOptimizer::makeRecord(const Job& job, int midx, long long t, int gpu) const {
    return ScheduleRecord{job.job_id, timelines_[midx].getSpec().server_id, t, gpu, t + job.duration};
}

bool LNSOptimizer::acceptIfBetter() {
    ScheduleMetrics m = evaluateSchedule(servers_, jobs_, current_);
    if (!m.valid) return false;
    if (m.combinedScore() < best_metrics_.combinedScore()) {
        best_metrics_ = m;
        return true;
    }
    return false;
}

bool LNSOptimizer::tryReassign(int job_id) {
    if (!current_.count(job_id)) return false;
    ScheduleRecord old = current_.at(job_id);
    const Job& job = job_map_.at(job_id);
    current_.erase(job_id);
    rebuildTimelines();

    ScheduleRecord best_rec = old;
    double best_score = best_metrics_.combinedScore();

    auto fit = feasible_.find(job_id);
    if (fit == feasible_.end()) {
        current_[job_id] = old;
        rebuildTimelines();
        return false;
    }
    for (const auto& [midx, min_gpu] : fit->second) {
        long long est = timelines_[midx].findEarliestStart(
            max((long long)job.release_time, 0LL), job.duration,
            min_gpu, job.cpu_cores, job.memory);
        if (est == LLONG_MAX) continue;

        ScheduleRecord cand = makeRecord(job, midx, est, min_gpu);
        current_[job_id] = cand;
        ScheduleMetrics m = evaluateSchedule(servers_, jobs_, current_);
        if (m.valid && m.combinedScore() < best_score) {
            best_score = m.combinedScore();
            best_rec = cand;
        }
        current_.erase(job_id);
    }

    current_[job_id] = best_rec;
    rebuildTimelines();
    return acceptIfBetter();
}

bool LNSOptimizer::tryShiftStart(int job_id) {
    if (!current_.count(job_id)) return false;
    ScheduleRecord old = current_.at(job_id);
    const Job& job = job_map_.at(job_id);
    auto it = machine_idx_.find(old.server_id);
    if (it == machine_idx_.end()) {
        throw std::runtime_error("LNSOptimizer::tryShiftStart: unknown server_id " + std::to_string(old.server_id));
    }
    int midx = it->second;
    int gpu = old.gpu_used;

    current_.erase(job_id);
    rebuildTimelines();

    ScheduleRecord best_rec = old;
    double best_score = best_metrics_.combinedScore();

    vector<long long> candidates;
    long long est = timelines_[midx].findEarliestStart(
        job.release_time, job.duration, gpu, job.cpu_cores, job.memory);
    if (est != LLONG_MAX) candidates.push_back(est);
    for (long long dt : {0LL, 1LL, 2LL, 5LL, 10LL, 20LL, 50LL, 100LL}) {
        long long t = old.start_time - dt;
        if (t >= job.release_time) candidates.push_back(t);
        candidates.push_back(old.start_time + dt);
    }
    sort(candidates.begin(), candidates.end());
    candidates.erase(unique(candidates.begin(), candidates.end()), candidates.end());

    for (long long t : candidates) {
        ResourceSnapshot avail = timelines_[midx].queryMin(t, job.duration);
        if (avail.gpu < gpu || avail.cpu < job.cpu_cores || avail.memory < job.memory) continue;

        ScheduleRecord cand = makeRecord(job, midx, t, gpu);
        current_[job_id] = cand;
        ScheduleMetrics m = evaluateSchedule(servers_, jobs_, current_);
        if (m.valid && m.combinedScore() < best_score) {
            best_score = m.combinedScore();
            best_rec = cand;
        }
        current_.erase(job_id);
    }

    current_[job_id] = best_rec;
    rebuildTimelines();
    return acceptIfBetter();
}

bool LNSOptimizer::destroyRepair(int k) {
    vector<int> ids;
    for (const auto& [id, _] : current_) ids.push_back(id);
    if (ids.empty()) return false;

    // 保存旧记录以便失败时恢复
    vector<pair<int, ScheduleRecord>> saved;
    shuffle(ids.begin(), ids.end(), rng_);
    k = min(k, (int)ids.size());
    for (int i = 0; i < k; ++i) {
        int id = ids[i];
        if (current_.count(id)) {
            saved.emplace_back(id, current_.at(id));
            current_.erase(id);
        }
    }

    rebuildTimelines();

    // 按权重和时长排序，优先恢复高权重短任务（通过 job_map_ 获取属性）
    sort(saved.begin(), saved.end(), [this](const auto& a, const auto& b) {
        const Job& ja = job_map_.at(a.first);
        const Job& jb = job_map_.at(b.first);
        if (ja.weight != jb.weight) return ja.weight > jb.weight;
        return ja.duration < jb.duration;
    });

    // 尝试重新插入所有被移除的任务
    bool all_restored = true;
    for (auto& [job_id, old_rec] : saved) {
        const Job& job = job_map_.at(job_id);
        ScheduleRecord best_rec;
        double best_score = 1e100;
        bool found = false;

        auto fit = feasible_.find(job_id);
        if (fit == feasible_.end()) {
            // 无法找到可行机器，恢复旧记录
            current_[job_id] = old_rec;
            continue;
        }
        for (const auto& [midx, min_gpu] : fit->second) {
            long long est = timelines_[midx].findEarliestStart(
                job.release_time, job.duration, min_gpu, job.cpu_cores, job.memory);
            if (est == LLONG_MAX) continue;

            ScheduleRecord cand = makeRecord(job, midx, est, min_gpu);
            current_[job_id] = cand;
            ScheduleMetrics m = evaluateSchedule(servers_, jobs_, current_);
            if (m.valid && m.combinedScore() < best_score) {
                best_score = m.combinedScore();
                best_rec = cand;
                found = true;
            }
            current_.erase(job_id);
        }

        if (found) {
            current_[job_id] = best_rec;
            rebuildTimelines();
        } else {
            // 找不到合适位置，恢复旧记录
            current_[job_id] = old_rec;
            all_restored = false;
        }
    }

    rebuildTimelines();
    // 如果所有任务都成功重新插入，则接受改善
    if (all_restored) {
        return acceptIfBetter();
    } else {
        // 部分失败，但已经恢复了所有记录，返回 false（无改善）
        return false;
    }
}

vector<ScheduleRecord> LNSOptimizer::optimize(double time_limit_sec) {
    auto start = steady_clock::now();
    int iter = 0;

    while (duration<double>(steady_clock::now() - start).count() < time_limit_sec) {
        int op = iter % 3;
        int jid = 1 + (rng_() % (int)jobs_.size());
        bool improved = false;

        if (op == 0) improved = tryReassign(jid);
        else if (op == 1) improved = tryShiftStart(jid);
        else improved = destroyRepair(2 + rng_() % 3);

        if (!improved) rebuildTimelines();
        ++iter;
    }

    vector<ScheduleRecord> result;
    for (int id = 1; id <= (int)jobs_.size(); ++id) {
        auto it = current_.find(id);
        if (it == current_.end()) {
            throw std::runtime_error("LNSOptimizer::optimize: missing job " + std::to_string(id));
        }
        result.push_back(it->second);
    }
    return result;
}