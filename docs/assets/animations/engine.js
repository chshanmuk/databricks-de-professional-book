/* Step-through animation engine.
 * Steps are cumulative: each step can show (on), hide (off), dim, move elements and change text.
 * hl (highlight) applies only to the current step.
 * Written by Chadaram Shanmuk for "Databricks Data Engineer Professional — The Complete Study Book".
 */
var Anim = (function () {
  function $(id) { return document.getElementById(id); }
  function run(cfg) {
    var steps = cfg.steps, i = 0, timer = null;
    var root = document.querySelector(".anim");
    var cap = root.querySelector(".caption");
    var dots = root.querySelector(".dots");
    var count = root.querySelector(".count");
    var play = root.querySelector(".play");
    var els = Array.prototype.slice.call(document.querySelectorAll("svg .el"));
    var initial = {};
    els.forEach(function (e) { initial[e.id] = { text: e.tagName === "text" ? e.textContent : null, hidden: e.classList.contains("hide") }; });
    steps.forEach(function (_, k) {
      var d = document.createElement("span");
      d.title = "Step " + (k + 1);
      d.onclick = function () { stop(); go(k); };
      dots.appendChild(d);
    });
    function apply(k) {
      var state = {};
      els.forEach(function (e) { state[e.id] = { hidden: initial[e.id].hidden, dim: false, move: null, text: initial[e.id].text, fill: null }; });
      for (var s = 0; s <= k; s++) {
        var st = steps[s];
        (st.on || []).forEach(function (id) { if (state[id]) { state[id].hidden = false; state[id].dim = false; } });
        (st.off || []).forEach(function (id) { if (state[id]) state[id].hidden = true; });
        (st.dim || []).forEach(function (id) { if (state[id]) state[id].dim = true; });
        (st.undim || []).forEach(function (id) { if (state[id]) state[id].dim = false; });
        Object.keys(st.move || {}).forEach(function (id) { if (state[id]) state[id].move = st.move[id]; });
        Object.keys(st.text || {}).forEach(function (id) { if (state[id]) state[id].text = st.text[id]; });
        Object.keys(st.fill || {}).forEach(function (id) { if (state[id]) state[id].fill = st.fill[id]; });
      }
      els.forEach(function (e) {
        var v = state[e.id];
        e.classList.toggle("hide", v.hidden);
        e.classList.toggle("dim", v.dim);
        e.classList.toggle("hl", (steps[k].hl || []).indexOf(e.id) >= 0);
        e.style.transform = v.move ? "translate(" + v.move[0] + "px," + v.move[1] + "px)" : "";
        if (v.text !== null && e.tagName === "text") e.textContent = v.text;
        if (v.fill) { var r = e.querySelector("rect,circle") || e; r.style.fill = v.fill; } else {
          var r2 = e.querySelector("rect,circle") || e; r2.style.fill = ""; }
      });
      cap.innerHTML = steps[k].cap;
      count.textContent = "Step " + (k + 1) + " of " + steps.length;
      Array.prototype.forEach.call(dots.children, function (d, j) { d.classList.toggle("on", j <= k); });
    }
    function go(k) { i = Math.max(0, Math.min(steps.length - 1, k)); apply(i); }
    function stop() { clearInterval(timer); timer = null; play.textContent = "▶ Play"; }
    function start() {
      if (i >= steps.length - 1) go(0);
      play.textContent = "❚❚ Pause";
      timer = setInterval(function () { if (i >= steps.length - 1) { stop(); return; } go(i + 1); }, cfg.interval || 4200);
    }
    root.querySelector(".prev").onclick = function () { stop(); go(i - 1); };
    root.querySelector(".next").onclick = function () { stop(); go(i + 1); };
    root.querySelector(".restart").onclick = function () { stop(); go(0); };
    play.onclick = function () { timer ? stop() : start(); };
    document.addEventListener("keydown", function (e) {
      if (e.key === "ArrowRight") { stop(); go(i + 1); }
      if (e.key === "ArrowLeft") { stop(); go(i - 1); }
      if (e.key === " ") { e.preventDefault(); timer ? stop() : start(); }
    });
    go(0);
  }
  return { run: run };
})();
