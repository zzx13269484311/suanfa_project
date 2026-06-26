import sys
import os
import glob
import datetime
from collections import defaultdict

try:
    import pandas as pd
    PANDAS_AVAILABLE = True
except ImportError:
    PANDAS_AVAILABLE = False
    print("⚠️ 提示: 未安装 pandas 和 openpyxl，无法生成 Excel 表格，仅可在控制台打印。")
    print("   请在 WSL 中运行: pip3 install pandas openpyxl\n")

# =====================================================================
# ⭐ 假设全班最优和最差值区域（你可随时手动修改）
# =====================================================================
ASSUMED_BEST_WAIT = 0
ASSUMED_BEST_MEMORY = 0
ASSUMED_BEST_FINISH = 0

ASSUMED_WORST_WAIT = 7100000000.0
ASSUMED_WORST_MEMORY = 10000.0
ASSUMED_WORST_FINISH = 300000.0
# =====================================================================

def evaluate_schedule(in_file, out_file):
    try:
        with open(in_file, 'r') as f:
            data = list(map(int, f.read().split()))
    except FileNotFoundError:
        return {"status": "非法", "error": f"找不到输入文件 {in_file}"}
    
    idx = 0
    M, N = data[idx], data[idx+1]
    idx += 2
    
    servers = {}
    for _ in range(M):
        s_id = _ + 1
        G, VG, C, R = data[idx], data[idx+1], data[idx+2], data[idx+3]
        servers[s_id] = {'G': G, 'VG': VG, 'C': C, 'R': R}
        idx += 4
        
    jobs_input = {}
    for _ in range(N):
        j_id = _ + 1
        r, p, g, v, c, m, w = data[idx], data[idx+1], data[idx+2], data[idx+3], data[idx+4], data[idx+5], data[idx+6]
        jobs_input[j_id] = {'r': r, 'p': p, 'g': g, 'v': v, 'c': c, 'm': m, 'w': w}
        idx += 7

    jobs_output = {}
    with open(out_file, 'r') as f:
        lines = f.readlines()
        if len(lines) != N:
            return {"status": "非法", "error": f"行数({len(lines)}) != 任务数({N})"}
        for line in lines:
            parts = list(map(int, line.split()))
            if len(parts) != 5:
                return {"status": "非法", "error": f"格式错: {line}"}
            j_id, s_id, t, u, F = parts
            jobs_output[j_id] = {'s': s_id, 't': t, 'u': u, 'F': F}

    if len(jobs_output) != N:
        return {"status": "非法", "error": "任务ID缺失或重复"}
    
    E_wait = 0
    H = 0
    events = [] 
    for j_id, job_in in jobs_input.items():
        if j_id not in jobs_output:
            return {"status": "非法", "error": f"缺失任务 {j_id}"}
        job_out = jobs_output[j_id]
        s_id = job_out['s']; t = job_out['t']; u = job_out['u']; F = job_out['F']
        server = servers[s_id]
        
        if t < job_in['r']: return {"status": "非法", "error": f"任务 {j_id} 开始 {t} < 提交 {job_in['r']}"}
        if F != t + job_in['p']: return {"status": "非法", "error": f"任务 {j_id} F != t+p"}
        if u < job_in['g']: return {"status": "非法", "error": f"任务 {j_id} u 不足"}
        if u > server['G']: return {"status": "非法", "error": f"任务 {j_id} u 超服务器G"}
        if job_in['v'] > u * server['VG']: return {"status": "非法", "error": f"任务 {j_id} 显存超"}
        if job_in['c'] > server['C']: return {"status": "非法", "error": f"任务 {j_id} CPU超"}
        if job_in['m'] > server['R']: return {"status": "非法", "error": f"任务 {j_id} 内存超"}

        E_wait += job_in['w'] * (t - job_in['r'])
        if F > H: H = F
        events.append((t, 'START', j_id)); events.append((F, 'END', j_id))
        jobs_output[j_id]['v'] = job_in['v']; jobs_output[j_id]['c'] = job_in['c']
        jobs_output[j_id]['m'] = job_in['m']; jobs_output[j_id]['s'] = s_id

    events.sort(key=lambda x: x[0])
    E_memory_sum = 0
    current_time = events[0][0] if events else 0
    events_idx = 0
    running_on_server = defaultdict(list)

    while events_idx < len(events):
        next_time = events[events_idx][0]
        if next_time > current_time and running_on_server:
            for s_id, server in servers.items():
                total_v = total_c = total_m = 0
                for j_id in running_on_server[s_id]:
                    jo = jobs_output[j_id]
                    total_v += jo['v']; total_c += jo['c']; total_m += jo['m']
                if total_c > server['C']: return {"status": "非法", "error": f"服务器 {s_id} CPU并发超"}
                if total_m > server['R']: return {"status": "非法", "error": f"服务器 {s_id} 内存并发超"}
                free_memory = server['G'] * server['VG'] - total_v
                if free_memory < 0: return {"status": "非法", "error": f"服务器 {s_id} 显存并发超"}
                E_memory_sum += free_memory * (next_time - current_time)
        
        current_time = next_time
        while events_idx < len(events) and events[events_idx][0] == current_time:
            _, e_type, j_id = events[events_idx]
            s_id = jobs_output[j_id]['s']
            if e_type == 'START': running_on_server[s_id].append(j_id)
            elif e_type == 'END': running_on_server[s_id].remove(j_id)
            events_idx += 1

    E_finish = H
    E_memory = E_memory_sum / H if H > 0 else 0

    return {"status": "合法", "E_wait": E_wait, "E_memory": E_memory, "E_finish": E_finish}

def calc_score(value, best, worst):
    if worst == best: return 0.0
    return (value - best) / (worst - best)

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("使用方法: python3 evaluator.py <数据集文件夹路径>")
        print("示例: python3 evaluator.py data/")
        sys.exit(1)
        
    folder_path = sys.argv[1]
    in_files = sorted(glob.glob(os.path.join(folder_path, "*.in")))
    
    if not in_files:
        print(f"在路径 {folder_path} 下没有找到 .in 文件")
        sys.exit(1)

    all_results = []
    total_E_jk = 0.0
    total_valid = 0
    total_illegal = 0
    illegal_list = []

    print("正在评估所有测试用例...")
    
    for in_file in in_files:
        base_name = os.path.basename(in_file)
        out_file = in_file.replace(".in", ".out")
        
        res = evaluate_schedule(in_file, out_file)
        
        if res["status"] == "非法":
            total_illegal += 1
            illegal_list.append(base_name)
            all_results.append({
                "文件名": base_name,
                "E_wait": -1,
                "E_memory": -1,
                "E_finish": -1,
                "E_jk": 3.0, # 非法用例直接记 3 分
                "状态": f"非法: {res['error']}"
            })
            total_E_jk += 3.0
        else:
            total_valid += 1
            wait = res['E_wait']
            mem = res['E_memory']
            fin = res['E_finish']
            
            norm_wait = calc_score(wait, ASSUMED_BEST_WAIT, ASSUMED_WORST_WAIT)
            norm_mem = calc_score(mem, ASSUMED_BEST_MEMORY, ASSUMED_WORST_MEMORY)
            norm_fin = calc_score(fin, ASSUMED_BEST_FINISH, ASSUMED_WORST_FINISH)
            E_jk = (norm_wait + norm_mem + norm_fin) / 3.0
            
            total_E_jk += E_jk
            all_results.append({
                "文件名": base_name,
                "E_wait": wait,
                "E_memory": round(mem, 2),
                "E_finish": fin,
                "E_jk": round(E_jk, 6),
                "状态": "合法"
            })

    K = len(in_files)
    if K > 0:
        avg_total_score = total_E_jk / K
    else:
        avg_total_score = 0.0

    # ========================================
    # 控制台打印
    # ========================================
    print("\n" + "="*100)
    print(f"{'文件名':<20} {'E_wait':<18} {'E_memory':<18} {'E_finish':<12} {'E_jk':<12} {'状态'}")
    print("-"*100)
    for row in all_results:
        if row['状态'] == "合法":
            print(f"{row['文件名']:<20} {row['E_wait']:<18} {row['E_memory']:<18} {row['E_finish']:<12} {row['E_jk']:<12} {row['状态']}")
        else:
            print(f"{row['文件名']:<20} {'-':<18} {'-':<18} {'-':<12} {row['E_jk']:<12} {row['状态']}")
    
    print("="*100)
    print(f"📊 最终总评估值 (E_total) = {avg_total_score:.6f}   【越小越好】")
    print(f"   ✅ 合法用例: {total_valid} 个")
    print(f"   ❌ 非法用例: {total_illegal} 个")
    if illegal_list:
        print(f"   ⚠️  非法文件: {', '.join(illegal_list)}")
    print("="*100)
    print(f"📝 当前假设基准配置说明：")
    print(f"   - 最优值：E_wait=0, E_memory=0, E_finish=0")
    print(f"   - 最差值：E_wait={ASSUMED_WORST_WAIT}, E_memory={ASSUMED_WORST_MEMORY}GB, E_finish={ASSUMED_WORST_FINISH}")
    print("   (提示: 当你的 E_total 越来越接近 0 时，说明算法进步了)")
    print("="*100)

    # ========================================
    # 生成并保存 Excel
    # ========================================
    if PANDAS_AVAILABLE:
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        excel_filename = f"evaluation_results_{timestamp}.xlsx"
        df = pd.DataFrame(all_results)
        
        # 将非法报告的过长文字截断以防止 Excel 崩溃
        df['状态'] = df['状态'].apply(lambda x: x[:20] + '...' if len(str(x)) > 20 else x)
        
        df.to_excel(excel_filename, index=False, engine='openpyxl')
        print(f"💾 明细报告已保存至 Excel 文件: {excel_filename}")
        print("   (每次运行会生成新文件，方便你对比不同版本算法的优化效果)")
    else:
        print("💾 [未导出 Excel] 请确保安装 pandas 和 openpyxl 以使用此功能。")