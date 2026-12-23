/* Worked-scenario step-through for the book.
 * Markup (Markdown with md_in_html):
 *   <div class="scenario" data-title="Scenario 4.1: ..." markdown>
 *   <div class="sc-step" data-label="Problem" markdown> ... </div>
 *   <div class="sc-step" data-label="Exam twist" data-kind="twist" markdown> ... </div>
 *   </div>
 * One step shows at a time, with tabs, Back/Next and a progress bar. Print shows every step.
 * Written by Chadaram Shanmuk for this book.
 */
(function () {
  "use strict";
  function build(sc) {
    if (sc.dataset.ready) return;
    sc.dataset.ready = "1";
    var steps = Array.prototype.slice.call(sc.querySelectorAll(":scope > .sc-step"));
    if (!steps.length) return;
    var head = document.createElement("div");
    head.className = "sc-head";
    var title = document.createElement("div");
    title.className = "sc-title";
    title.textContent = sc.getAttribute("data-title") || "Worked scenario";
    head.appendChild(title);
    var tabs = document.createElement("div");
    tabs.className = "sc-tabs";
    head.appendChild(tabs);
    var bar = document.createElement("div");
    bar.className = "sc-bar";
    var fill = document.createElement("span");
    bar.appendChild(fill);
    head.appendChild(bar);
    sc.insertBefore(head, sc.firstChild);
    var foot = document.createElement("div");
    foot.className = "sc-foot";
    var back = document.createElement("button");
    back.type = "button"; back.textContent = "◀ Back"; back.className = "sc-btn secondary";
    var next = document.createElement("button");
    next.type = "button"; next.className = "sc-btn";
    var count = document.createElement("span");
    count.className = "sc-count";
    foot.appendChild(back); foot.appendChild(count); foot.appendChild(next);
    sc.appendChild(foot);
    var i = 0;
    steps.forEach(function (s, k) {
      var lab = s.getAttribute("data-label") || ("Step " + (k + 1));
      var h = document.createElement("div");
      h.className = "sc-print-label";
      h.textContent = (k + 1) + ". " + lab;
      s.insertBefore(h, s.firstChild);
      var t = document.createElement("button");
      t.type = "button";
      t.className = "sc-tab" + (s.getAttribute("data-kind") === "twist" ? " twist" : "");
      t.textContent = (k + 1) + " " + lab;
      t.onclick = function () { go(k); };
      tabs.appendChild(t);
    });
    function go(k) {
      i = Math.max(0, Math.min(steps.length - 1, k));
      steps.forEach(function (s, j) { s.classList.toggle("on", j === i); });
      Array.prototype.forEach.call(tabs.children, function (t, j) {
        t.classList.toggle("on", j === i); t.classList.toggle("seen", j < i);
      });
      fill.style.width = (100 * (i + 1) / steps.length) + "%";
      count.textContent = "Step " + (i + 1) + " of " + steps.length;
      back.disabled = i === 0;
      next.textContent = i === steps.length - 1 ? "⟲ Start over" : "Next ▶";
    }
    back.onclick = function () { go(i - 1); };
    next.onclick = function () {
      if (i === steps.length - 1) { go(0); sc.scrollIntoView({ block: "start", behavior: "smooth" }); }
      else go(i + 1);
    };
    go(0);
  }
  function init() { document.querySelectorAll(".scenario").forEach(build); }
  if (window.document$ && window.document$.subscribe) window.document$.subscribe(init);
  else if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init);
  else init();
})();
