Anim.run({interval:4200,steps:[
{
"cap": "<b>Four rows arrive.</b> Row 2 has a negative amount and row 3 has a NULL amount.",
"on": [
"in"
],
"hl": [
"in"
]
},
{
"cap": "<b>One rule, three possible actions.</b> The rule is a SQL boolean expression.",
"on": [
"rule"
],
"hl": [
"rule"
]
},
{
"cap": "<b>expect</b> (warn) keeps every row and records how many failed. Use it to watch quality without blocking data.",
"on": [
"wo",
"wm",
"w"
],
"hl": [
"w",
"wo"
]
},
{
"cap": "<b>expect_or_drop</b> writes only the rows that pass and counts the dropped ones.",
"on": [
"do",
"dm",
"d"
],
"hl": [
"d",
"do"
]
},
{
"cap": "<b>expect_or_fail</b> stops the update at the first failing row; nothing from this update is committed for that table.",
"on": [
"fo",
"fm",
"f"
],
"hl": [
"f",
"fo"
]
},
{
"cap": "<b>Watch the NULL.</b> A rule that evaluates to NULL fails the expectation, so row 3 is dropped too. Write <code>amount IS NOT NULL AND amount &gt; 0</code> to be explicit.",
"on": [
"null"
],
"hl": [
"null"
]
},
{
"cap": "<b>Where the numbers go:</b> the pipeline UI and the event log, which you can query for dashboards and alerts.",
"on": [
"ev"
],
"hl": [
"ev"
]
}
]});
