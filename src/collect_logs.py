from pathlib import Path

def parse_log_path(path: Path) -> dict:
    """#Extract dag_id, run_id, task_id and attempt from a task log path.

    #Example path:
    #logs/dag_id=hello_failure/run_id=manual__.../task_id=extract/attempt=1.log
    """
    result = {
        "dag_id": None,
        "run_id": None, 
        "task_id": None,
        "attempt": None,
    }

    for p in path.parts:
        if "="in p:
            p =p.split("=",1)
            key , value = p
            if key in result:
                result[key]=value



    attempt = path.stem.split("=")[-1]
    if path.stem.startswith("attempt="):
        if attempt.isdigit():
            result["attempt"] = int(attempt)
        else :
            result["attempt"] = attempt


    return result


def collect_runs(logs_dir: str) -> dict:
    """Group all task logs by (dag_id, run_id).
    
    Return something like: 
    {("hello_failure", "manual__..."): {"extract": "<log text>", "transform": "<log text>"}}
    """
    root = Path(logs_dir)
    log_files = root.rglob("*.log")

    dic={}
    for logfile in log_files:
        if any (component.startswith("dag_id=") for component in logfile.parts):
            parsed = parse_log_path(logfile)

            dag_id = parsed["dag_id"]
            run_id = parsed["run_id"]
            task_id = parsed["task_id"]
            attempt = parsed["attempt"]
            log_content = logfile.read_text(encoding="utf-8")

            dag_run_tuple = (dag_id , run_id)

            if dag_run_tuple not in dic:
                # Situation A: Creating DAG run + task + attempt
                dic[dag_run_tuple]= {task_id :{attempt: log_content}}
            elif  task_id not in dic[dag_run_tuple]:
                # Situation B : Creating task + attempt
                dic[dag_run_tuple][task_id ]={attempt : log_content}
            else:
                dic[dag_run_tuple][task_id][attempt]= log_content

            
            

    return dic


if __name__=="__main__":
    runs = collect_runs("logs")
    for (dag_id , run_id), tasks in runs.items():
        print(dag_id, run_id, list(tasks))