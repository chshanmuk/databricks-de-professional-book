var RUN='rgba(51,102,204,.35)', OK='rgba(46,139,87,.4)', BAD='rgba(198,40,40,.45)';
Anim.run({steps:[
 {cap:"<b>A run starts.</b> <code>validate</code> runs and sets the task values <code>row_count = 3</code> and <code>regions = [emea, apac, amer]</code>.", fill:{validate:RUN}, hl:["validate"]},
 {cap:"<b>If/else.</b> <code>has_rows</code> compares <code>{{tasks.validate.values.row_count}}</code> with 0. The outcome is <b>true</b>, so <code>notify_empty</code> (the false branch) is marked <b>Excluded</b>, which isn't a failure.", fill:{validate:OK, has:OK}, dim:["notify"], on:["st_notify"], hl:["has"]},
 {cap:"<b>For each fan-out.</b> The loop reads <code>regions</code> as its inputs. With <code>concurrency: 2</code>, emea and apac start, each receiving its element as <code>{{input}}</code>. amer waits.", fill:{emea:RUN, apac:RUN}, on:["st_amer"], hl:["emea","apac"]},
 {cap:"<b>A slot frees up.</b> emea succeeds, so amer starts. apac hits an error and fails (after any retries configured on the nested task).", fill:{emea:OK, apac:BAD, amer:RUN}, off:["st_amer"], hl:["apac","amer"]},
 {cap:"<b>The loop fails because one iteration failed.</b> <code>publish</code> (Run if ALL_SUCCESS) is <b>skipped</b>. <code>cleanup</code> (Run if ALL_DONE) <b>still runs</b>, which is why clean-up tasks use ALL_DONE.", fill:{amer:OK, cleanup:OK}, dim:["publish"], on:["st_pub","st_clean"], hl:["cleanup"]},
 {cap:"<b>Repair the run</b> after fixing the bug. Only the failed iteration (apac) and the tasks that didn't succeed are rerun, in the <b>same run</b>, so emea and amer aren't reprocessed.", text:{runlbl:"Run #1 · repair"}, fill:{apac:RUN}, undim:["publish"], off:["st_pub","st_clean"], hl:["apac"]},
 {cap:"<b>Repair complete.</b> apac succeeds, the For each task succeeds, and <code>publish</code> runs. The run history shows the original attempt and the repair together.", fill:{apac:OK, publish:OK}, hl:["publish"]}
]});
