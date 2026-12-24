#!/nopt/nlr/apps/kestrel-cpu/anaconda3/2025.12-2/bin/python
"""Submit EMIS post-processing and/or plotting jobs with torc.

Template: EMISAgentSimulation.jl/postprocessing/templates/. Keep it in one folder with
    pp_settings.yaml, pp_cases.csv, run_postprocessing.sh       (post-processing)
    plot_settings.yaml, plot_cases.csv, run_plotting.sh          (plotting; template in plotting/templates/)
and run it from anywhere:

    ./submit_workflow.py postprocess     one torc job (one node) per row of pp_cases.csv
    ./submit_workflow.py plot            one plotting job for plot_settings.yaml (runs must be post-processed)
    ./submit_workflow.py all             both; the plotting job waits for every post-processing job and plots the runs
                                         of pp_cases.csv (labels from its 'label' column), not plot_cases.csv:
                                         results_dir = output_dir, num_years = the smallest num_years of those runs,
                                         cost_years (system cost divisor) = each run's own num_years;
                                         plot_dir, formats and dpi come from plot_settings.yaml
options:
    --dry-run              check the inputs and write the workflow file, do not submit
    --skip-existing        leave out runs whose output folder exists (default: stop, since post-processing would
                           skip them silently; delete the folder to redo a run)
    --name NAME            workflow name (default: emis_<mode>_<date-time>)
    --qos QOS              Slurm QOS of every job, e.g. high (default: slurm.<postprocess|plot>.qos in pp_settings.yaml)
    --pp-settings FILE     other settings files (default: the ones next to this script)
    --plot-settings FILE

Workflow files go to torc/workflows/<name>.yaml, job logs to torc_output/<name>/ (next to this script).
"""
import argparse
import csv
import datetime
import os
import subprocess
import sys

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))


def die(msg):
    sys.exit(f"submit_workflow: {msg}")


def load_yaml(path):
    if not os.path.isfile(path):
        die(f"settings file not found: {path}")
    with open(path) as fh:
        y = yaml.safe_load(fh) or {}
    if not isinstance(y, dict):
        die(f"{path}: expected key: value settings")
    return y


def resolve(base_file, p):
    return os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(base_file)), os.path.expanduser(str(p))))


def read_csv(path, allowed, required):
    if not os.path.isfile(path):
        die(f"cases file not found: {path}")
    with open(path, newline="") as fh:
        rows = [r for r in csv.reader(fh) if r and not r[0].lstrip().startswith("#")]
    if not rows:
        die(f"{path}: no header row")
    header = [h.strip() for h in rows[0]]
    unknown = set(header) - set(allowed)
    if unknown:
        die(f"{path}: unknown column(s) {', '.join(sorted(unknown))}; allowed: {', '.join(allowed)}")
    for r in required:
        if r not in header:
            die(f"{path}: needs a '{r}' column")
    out = []
    for i, r in enumerate(rows[1:], 1):
        if not any(c.strip() for c in r):
            continue
        out.append({h: (r[j].strip() if j < len(r) else "") for j, h in enumerate(header)} | {"_row": i})
    if not out:
        die(f"{path}: no cases")
    return out


def as_bool(v, where):
    s = v.strip().lower()
    if s in ("", "true", "yes", "y", "1"):
        return True
    if s in ("false", "no", "n", "0"):
        return False
    die(f"{where}: expected true/false, got '{v}'")


def as_int(v, default, where):
    if v == "" or v is None:
        return default
    try:
        return int(v)
    except ValueError:
        die(f"{where}: expected an integer, got '{v}'")


def pp_jobs(settings_file, skip_existing):
    """(jobs, output_dir, settings, cases) for pp_cases.csv; checks every run before anything is submitted.
    cases = every run of the file (also those left out by --skip-existing): run, label, num_years, run_dir."""
    s = load_yaml(settings_file)
    allowed = {"emis_repo", "cases", "output_dir", "num_years", "num_zones", "scenario", "slurm"}
    unknown = set(s) - allowed
    if unknown:
        die(f"{settings_file}: unknown setting(s) {', '.join(sorted(unknown))}; allowed: {', '.join(sorted(allowed))}")
    for k in ("cases", "output_dir", "num_years", "num_zones"):
        if s.get(k) in (None, ""):
            die(f"{settings_file}: '{k}' is required")
    out_dir = resolve(settings_file, s["output_dir"])
    if "<" in out_dir:
        die(f"{settings_file}: fill in output_dir (still the template placeholder)")
    cases_file = resolve(settings_file, s["cases"])
    rows = read_csv(cases_file, ["run_dir", "label", "num_years", "num_zones", "category", "case_data"], ["run_dir"])
    jobs, seen, cases = [], set(), []
    for r in rows:
        where = f"{cases_file} data row {r['_row']}"
        run_dir = os.path.normpath(resolve(cases_file, r["run_dir"])) if r["run_dir"] else die(f"{where}: empty run_dir")
        run = os.path.basename(run_dir)
        if run in seen:
            die(f"{where}: run {run} listed twice")
        seen.add(run)
        ny = as_int(r.get("num_years", ""), s["num_years"], where + " num_years")
        nz = as_int(r.get("num_zones", ""), s["num_zones"], where + " num_zones")
        category = r.get("category") or run
        if not os.path.isdir(run_dir):
            die(f"{where}: run folder not found: {run_dir}")
        if not os.path.isfile(os.path.join(run_dir, f"simulation_data_year_{ny}.h5")):
            done = sorted(int(f[21:-3]) for f in os.listdir(run_dir)
                          if f.startswith("simulation_data_year_") and f.endswith(".h5"))
            die(f"{where}: {run} has no simulation_data_year_{ny}.h5 (finished years: {done[-1] if done else 'none'})")
        if category not in run:
            die(f"{where}: category '{category}' is not part of the run name {run} (the per-case tables would be empty)")
        cases.append({"run": run, "label": r.get("label") or run, "num_years": ny, "run_dir": run_dir})
        if os.path.exists(os.path.join(out_dir, run)):
            if skip_existing:
                print(f"skip (output exists): {os.path.join(out_dir, run)}")
                continue
            die(f"{where}: output exists: {os.path.join(out_dir, run)} (post-processing would skip it; delete it to "
                f"redo the run, or pass --skip-existing)")
        cmd = [os.path.join(HERE, "run_postprocessing.sh"), "--run", run_dir, "--num-years", str(ny),
               "--num-zones", str(nz), "--category", category, "--output-dir", out_dir]
        if r.get("case_data"):
            cmd += ["--case-data", resolve(cases_file, r["case_data"])]
        if s.get("scenario"):
            cmd += ["--scenario", str(s["scenario"])]
        jobs.append({"name": f"pp_{run}", "run": run, "command": "bash " + " ".join(sh_quote(c) for c in cmd)})
    labels = [c["label"] for c in cases]
    dup = sorted({x for x in labels if labels.count(x) > 1})
    if dup:
        die(f"{cases_file}: duplicate label(s): {', '.join(dup)}")
    return jobs, out_dir, s, cases


def plot_from_pp(settings_file, out_dir, cases, wf_dir, name):
    """For `all`: plot settings + cases for this workflow from the post-processing cases. Returns the settings path."""
    s = load_yaml(settings_file)
    years = min(c["num_years"] for c in cases)
    plot_dir = resolve(settings_file, s["plot_dir"]) if s.get("plot_dir") else os.path.join(out_dir, "plots")
    cases_csv = os.path.join(wf_dir, name + "_plot_cases.csv")
    settings = {"results_dir": out_dir, "cases": cases_csv, "num_years": years, "plot_dir": plot_dir,
                "formats": s.get("formats", ["png", "pdf"]), "dpi": s.get("dpi", 300)}
    if s.get("ordc_years") is not None:
        settings["ordc_years"] = s["ordc_years"]
    os.makedirs(wf_dir, exist_ok=True)
    with open(cases_csv, "w", newline="") as fh:
        w = csv.writer(fh)
        # run_dir: raw run outputs for the ORDC figures; cost_years: each run's own processed horizon, the divisor of
        # its average annual system cost (num_years above is the smallest horizon, shared by the other figures)
        w.writerow(["run", "label", "run_dir", "cost_years"])
        w.writerows([c["run"], c["label"], c["run_dir"], c["num_years"]] for c in cases)
    path = os.path.join(wf_dir, name + "_plot_settings.yaml")
    with open(path, "w") as fh:
        fh.write(f"# written by submit_workflow.py all from {settings_file} and the post-processing cases\n")
        yaml.safe_dump(settings, fh, sort_keys=False)
    print(f"plotting (from pp_cases.csv): {', '.join(c['label'] for c in cases)}; num_years {years}"
          f" (smallest of the runs); plot_dir {plot_dir}")
    return path


def plot_check(settings_file, pp_out_dir, pp_runs):
    """Plotted runs must be post-processed already or by this workflow; returns results_dir."""
    s = load_yaml(settings_file)
    if s.get("results_dir") in (None, ""):
        die(f"{settings_file}: 'results_dir' is required")
    results_dir = resolve(settings_file, s["results_dir"])
    if pp_out_dir is not None and os.path.realpath(results_dir) != os.path.realpath(pp_out_dir):
        die(f"results_dir in {settings_file} ({results_dir}) is not output_dir of the post-processing ({pp_out_dir})")
    cases_file = resolve(settings_file, s.get("cases", "plot_cases.csv"))
    rows = read_csv(cases_file, ["run", "label", "plot", "cost_years", "run_dir"], ["run"])
    plotted = [r["run"] for r in rows if as_bool(r.get("plot", ""), f"{cases_file} data row {r['_row']} plot")]
    missing = [r for r in plotted if r not in pp_runs and not os.path.isdir(os.path.join(results_dir, r))]
    if missing:
        die(f"plotted run(s) not post-processed (no folder in {results_dir}) and not in this workflow: "
            f"{', '.join(missing)}")
    return results_dir, plotted


def sh_quote(s):
    return s if all(c.isalnum() or c in "/._-=:+," for c in s) else "'" + s.replace("'", "'\\''") + "'"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["postprocess", "plot", "all"])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--skip-existing", action="store_true")
    ap.add_argument("--name")
    ap.add_argument("--qos")
    ap.add_argument("--pp-settings", default=os.path.join(HERE, "pp_settings.yaml"))
    ap.add_argument("--plot-settings", default=os.path.join(HERE, "plot_settings.yaml"))
    a = ap.parse_args()
    pp_settings, plot_settings = os.path.abspath(a.pp_settings), os.path.abspath(a.plot_settings)

    s = load_yaml(pp_settings)   # emis_repo and slurm resources come from it in every mode
    repo = resolve(pp_settings, s.get("emis_repo", "/projects/gmlcmarkets/GS_EMIS_packages_AAYAD/EMISAgentSimulation.jl"))
    if not os.path.isdir(os.path.join(repo, "postprocessing")) or not os.path.isdir(os.path.join(repo, "plotting")):
        die(f"emis_repo {repo} has no postprocessing/ and plotting/")
    slurm = s.get("slurm") or {}
    account = slurm.get("account", "gmlcmarkets")

    def qos_of(r):   # --qos wins over the per-job-type setting; none = the account's default QOS
        q = a.qos or r.get("qos")
        return {"qos": str(q)} if q else {}

    name = a.name or f"emis_{a.mode}_{datetime.datetime.now():%Y%m%d_%H%M}"
    wf_dir, out_dir = os.path.join(HERE, "torc", "workflows"), os.path.join(HERE, "torc_output", name)
    jobs, pp_out, pp_cases = [], None, []
    if a.mode in ("postprocess", "all"):
        jobs, pp_out, _, pp_cases = pp_jobs(pp_settings, a.skip_existing)
        if not jobs and a.mode == "postprocess":
            die("nothing to post-process")
    plotted = []
    if a.mode == "plot":
        _, plotted = plot_check(plot_settings, None, set())
    elif a.mode == "all":
        plot_settings = plot_from_pp(plot_settings, pp_out, pp_cases, wf_dir, name)
        plotted = [c["run"] for c in pp_cases]
    for f in (["run_postprocessing.sh"] if jobs else []) + (["run_plotting.sh"] if a.mode != "postprocess" else []):
        if not os.path.isfile(os.path.join(HERE, f)):
            die(f"{f} missing next to this script ({HERE})")

    env = {"EMIS_REPO": repo}
    spec = {"name": name, "description": f"EMIS {a.mode}: {len(jobs)} post-processing job(s)"
                                         f"{', plotting of ' + ', '.join(plotted) if plotted else ''}",
            "jobs": [], "resource_requirements": [], "slurm_schedulers": [], "actions": []}
    pp_names = [j["name"] for j in jobs]
    if jobs:
        r = slurm.get("postprocess") or {}
        spec["jobs"] += [{"name": j["name"], "command": j["command"], "env": dict(env), "resource_requirements": "pp_node",
                          "scheduler": "pp_scheduler"} for j in jobs]
        spec["resource_requirements"].append({"name": "pp_node", "num_cpus": 104, "num_gpus": 0, "num_nodes": 1,
                                              "memory": "240g", "runtime": "PT12H"})
        spec["slurm_schedulers"].append({"name": "pp_scheduler", "account": account, "nodes": 1,
                                         "partition": r.get("partition", "standard"),
                                         "walltime": str(r.get("walltime", "12:00:00")),
                                         "extra": f"--job-name=pp_{name}"} | qos_of(r))
        spec["actions"].append({"trigger_type": "on_workflow_start", "action_type": "schedule_nodes",
                                "scheduler": "pp_scheduler", "scheduler_type": "slurm",
                                "num_allocations": len(jobs)})
    if a.mode in ("plot", "all"):
        r = slurm.get("plot") or {}
        job = {"name": "plot", "command": f"bash {sh_quote(os.path.join(HERE, 'run_plotting.sh'))} {sh_quote(plot_settings)}",
               "env": env | {"SLURM_SUBMIT_DIR": HERE}, "resource_requirements": "plot_node",
               "scheduler": "plot_scheduler"}
        if pp_names:
            job["depends_on"] = pp_names
            job["cancel_on_blocking_job_failure"] = True
        spec["jobs"].append(job)
        spec["resource_requirements"].append({"name": "plot_node", "num_cpus": 104, "num_gpus": 0, "num_nodes": 1,
                                              "memory": "200g", "runtime": "PT1H"})
        spec["slurm_schedulers"].append({"name": "plot_scheduler", "account": account, "nodes": 1,
                                         "partition": r.get("partition", "short"),
                                         "walltime": str(r.get("walltime", "01:00:00")),
                                         "extra": f"--job-name=plot_{name}"} | qos_of(r))
        spec["actions"].append({"trigger_type": "on_jobs_ready" if pp_names else "on_workflow_start",
                                "action_type": "schedule_nodes", "scheduler": "plot_scheduler",
                                "scheduler_type": "slurm", "num_allocations": 1} | ({"jobs": ["plot"]} if pp_names else {}))

    os.makedirs(wf_dir, exist_ok=True)
    path = os.path.join(wf_dir, name + ".yaml")
    with open(path, "w") as fh:
        yaml.safe_dump(spec, fh, sort_keys=False, width=200)
    print(f"wrote {path}")
    for j in spec["jobs"]:
        print(f"  {j['name']}: {j['command']}" + (f"  (after {', '.join(j['depends_on'])})" if "depends_on" in j else ""))
    if a.dry_run:
        print("dry run: not submitted")
        return
    os.makedirs(out_dir, exist_ok=True)
    subprocess.run(["torc", "submit", path, "-o", out_dir], check=True)
    print(f"job logs: {out_dir}/job_stdio/")


if __name__ == "__main__":
    main()
