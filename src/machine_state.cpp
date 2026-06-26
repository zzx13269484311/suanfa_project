#include "machine_state.h"
#include <algorithm> 

using namespace std;

MachineState::MachineState(ServerSpec server) : spec(server) {
    remaining_gpu = spec.gpu_count;
    remaining_cpu = spec.cpu_cores;
    remaining_memory = spec.memory;
}

int MachineState::getMinRequiredGpu(const Job& job) const {
    // 至少需要满足显存容量：每张卡显存 spec.gpu_memory
    int gpu_for_memory = (job.gpu_memory + spec.gpu_memory - 1) / spec.gpu_memory;
    return max(job.min_gpu, gpu_for_memory);
}

bool MachineState::canEverRun(const Job& job, int gpu_used) const {
    // 检查总资源能力（不关注当前剩余）
    return gpu_used <= spec.gpu_count &&
           job.gpu_memory <= gpu_used * spec.gpu_memory &&
           job.cpu_cores <= spec.cpu_cores &&
           job.memory <= spec.memory;
}

bool MachineState::canStart(const Job& job, int gpu_used) const {
    // 检查当前剩余资源是否足够
    return gpu_used <= remaining_gpu &&
           job.gpu_memory <= gpu_used * spec.gpu_memory &&
           job.cpu_cores <= remaining_cpu &&
           job.memory <= remaining_memory;
}

pair<ScheduleRecord, RunningJob> MachineState::startJob(const Job& job, long long current_time, int gpu_used) {
    // 前置条件：调用前应确保 canStart 为 true，此处不再重复检查
    long long finish_time = current_time + job.duration;

    remaining_gpu -= gpu_used;
    remaining_cpu -= job.cpu_cores;
    remaining_memory -= job.memory;

    RunningJob running_job{
        job.job_id,
        spec.server_id,
        finish_time,
        gpu_used,
        job.cpu_cores,
        job.memory,
    };
    // 使用 emplace 插入，若 job_id 已存在则覆盖（正常情况不会重复启动同一任务）
    running_jobs[job.job_id] = running_job;

    ScheduleRecord record{
        job.job_id,
        spec.server_id,
        current_time,
        gpu_used,
        finish_time,
    };

    return {record, running_job};
}

void MachineState::releaseJob(const RunningJob& running_job) {
    remaining_gpu += running_job.gpu_used;
    remaining_cpu += running_job.cpu_used;
    remaining_memory += running_job.memory_used;

    // 从 unordered_map 中删除
    running_jobs.erase(running_job.job_id);
}