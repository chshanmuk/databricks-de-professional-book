/* Quiz and mock-exam engine for the book.
 * Markup (written in Markdown with md_in_html):
 *   <div class="mcq" data-answer="B" data-section="5" markdown>
 *   **Q1.** Question stem
 *   - A. option
 *   - B. option
 *   ??? success "Answer"
 *       Explanation...
 *   </div>
 * Multi-answer questions use data-answer="A,C".
 * A page with <div class="mock-exam" data-minutes="120" markdown> ... </div> becomes a timed exam.
 * Written by Chadaram Shanmuk for this book.
 */
(function () {
  "use strict";

  function letterOf(li, idx) {
    var m = li.textContent.trim().match(/^([A-H])[.)]/);
    return m ? m[1] : String.fromCharCode(65 + idx);
  }

  function answersOf(mcq) {
    return (mcq.getAttribute("data-answer") || "").toUpperCase().split(/[,\s]+/).filter(Boolean);
  }

  function optionsOf(mcq) {
    var ul = mcq.querySelector(":scope > ul");
    return ul ? Array.prototype.slice.call(ul.children) : [];
  }

  function openDetails(mcq, open) {
    mcq.querySelectorAll("details").forEach(function (d) { d.open = open; });
  }

  function resultLine(mcq, ok, answers) {
    var r = mcq.querySelector(".mcq-result");
    if (!r) {
      r = document.createElement("div");
      r.className = "mcq-result";
      var ul = mcq.querySelector(":scope > ul");
      ul.parentNode.insertBefore(r, ul.nextSibling);
    }
    r.className = "mcq-result " + (ok ? "ok" : "bad");
    r.textContent = ok ? "Correct" : "Not quite. Correct answer: " + answers.join(", ");
  }

  function grade(mcq) {
    var answers = answersOf(mcq);
    var chosen = [];
    optionsOf(mcq).forEach(function (li, i) {
      var L = letterOf(li, i);
      li.classList.remove("correct", "wrong");
      if (answers.indexOf(L) >= 0) li.classList.add("correct");
      if (li.classList.contains("chosen")) {
        chosen.push(L);
        if (answers.indexOf(L) < 0) li.classList.add("wrong");
      }
    });
    var ok = chosen.length === answers.length && chosen.every(function (c) { return answers.indexOf(c) >= 0; });
    return { ok: ok, answered: chosen.length > 0, answers: answers };
  }

  /* ---------- Practice mode: instant feedback ---------- */
  function initPractice(mcq) {
    if (mcq.dataset.ready) return;
    mcq.dataset.ready = "1";
    mcq.classList.add("interactive");
    var multi = answersOf(mcq).length > 1;
    if (multi) {
      var hint = document.createElement("div");
      hint.className = "mcq-meta";
      hint.textContent = "Choose " + answersOf(mcq).length + " answers";
      mcq.insertBefore(hint, mcq.firstChild);
    }
    optionsOf(mcq).forEach(function (li) {
      li.addEventListener("click", function () {
        if (mcq.dataset.locked) return;
        if (!multi) optionsOf(mcq).forEach(function (o) { o.classList.remove("chosen"); });
        li.classList.toggle("chosen");
        var picked = optionsOf(mcq).filter(function (o) { return o.classList.contains("chosen"); }).length;
        if (picked >= answersOf(mcq).length) {
          var g = grade(mcq);
          resultLine(mcq, g.ok, g.answers);
          openDetails(mcq, true);
          mcq.dataset.locked = "1";
          saveChapterScore(g.ok);
        }
      });
    });
  }

  function saveChapterScore(ok) {
    try {
      var key = "bookquiz:" + location.pathname;
      var s = JSON.parse(localStorage.getItem(key) || '{"right":0,"total":0}');
      s.total += 1; if (ok) s.right += 1;
      localStorage.setItem(key, JSON.stringify(s));
    } catch (e) { /* storage unavailable */ }
  }

  /* ---------- Mock exam mode ---------- */
  function initMock(root) {
    if (root.dataset.ready) return;
    root.dataset.ready = "1";
    var minutes = parseInt(root.getAttribute("data-minutes") || "120", 10);
    var mcqs = Array.prototype.slice.call(root.querySelectorAll(".mcq"));
    var bar = document.createElement("div");
    bar.className = "mock-bar";
    bar.innerHTML =
      '<button class="start">Start timed exam</button>' +
      '<span class="timer">' + fmt(minutes * 60) + '</span>' +
      '<span class="progress">0 / ' + mcqs.length + ' answered</span>' +
      '<button class="submit secondary" disabled>Submit &amp; score</button>' +
      '<button class="reset secondary">Reset</button>';
    root.parentNode.insertBefore(bar, root);
    var timerEl = bar.querySelector(".timer"), prog = bar.querySelector(".progress");
    var startBtn = bar.querySelector(".start"), submitBtn = bar.querySelector(".submit");
    var handle = null, left = minutes * 60, running = false;

    // Before the exam starts, questions read like a normal page (answers collapsed).
    function updateProgress() {
      var n = mcqs.filter(function (m) { return m.querySelector("li.chosen"); }).length;
      prog.textContent = n + " / " + mcqs.length + " answered";
    }

    mcqs.forEach(function (mcq) {
      var multi = answersOf(mcq).length > 1;
      optionsOf(mcq).forEach(function (li) {
        li.addEventListener("click", function () {
          if (!running) return;
          if (!multi) optionsOf(mcq).forEach(function (o) { o.classList.remove("chosen"); });
          li.classList.toggle("chosen");
          updateProgress();
        });
      });
      if (multi) {
        var hint = document.createElement("div");
        hint.className = "mcq-meta";
        hint.textContent = "Choose " + answersOf(mcq).length + " answers";
        mcq.insertBefore(hint, mcq.firstChild);
      }
    });

    startBtn.addEventListener("click", function () {
      running = true;
      root.classList.add("mock-hidden");
      mcqs.forEach(function (m) { m.classList.add("interactive"); openDetails(m, false); });
      startBtn.disabled = true; submitBtn.disabled = false;
      var old = document.querySelector(".mock-summary"); if (old) old.remove();
      handle = setInterval(function () {
        left -= 1;
        timerEl.textContent = fmt(left);
        if (left <= 600) timerEl.classList.add("low");
        if (left <= 0) finish(true);
      }, 1000);
    });

    submitBtn.addEventListener("click", function () {
      var unanswered = mcqs.filter(function (m) { return !m.querySelector("li.chosen"); }).length;
      if (unanswered && !confirm(unanswered + " questions are unanswered. Submit anyway?")) return;
      finish(false);
    });

    bar.querySelector(".reset").addEventListener("click", function () {
      clearInterval(handle); running = false; left = minutes * 60;
      timerEl.textContent = fmt(left); timerEl.classList.remove("low");
      root.classList.remove("mock-hidden");
      mcqs.forEach(function (m) {
        m.classList.remove("interactive");
        optionsOf(m).forEach(function (o) { o.classList.remove("chosen", "correct", "wrong"); });
        var r = m.querySelector(".mcq-result"); if (r) r.remove();
        openDetails(m, false);
      });
      var old = document.querySelector(".mock-summary"); if (old) old.remove();
      startBtn.disabled = false; submitBtn.disabled = true; updateProgress();
    });

    function finish(timedOut) {
      clearInterval(handle); running = false;
      root.classList.remove("mock-hidden");
      var right = 0, bySection = {};
      mcqs.forEach(function (m) {
        var g = grade(m);
        resultLine(m, g.ok, g.answers);
        openDetails(m, true);
        m.classList.remove("interactive");
        var s = m.getAttribute("data-section") || "?";
        bySection[s] = bySection[s] || { right: 0, total: 0 };
        bySection[s].total += 1;
        if (g.ok) { right += 1; bySection[s].right += 1; }
      });
      submitBtn.disabled = true;
      var pct = Math.round((right / mcqs.length) * 100);
      var names = window.BOOK_SECTIONS || {};
      var rows = Object.keys(bySection).sort().map(function (k) {
        var v = bySection[k];
        return "<tr><td>" + (names[k] || ("Section " + k)) + "</td><td>" + v.right + " / " + v.total +
          "</td><td>" + Math.round((v.right / v.total) * 100) + "%</td></tr>";
      }).join("");
      var sum = document.createElement("div");
      sum.className = "mock-summary";
      sum.innerHTML = "<h3>" + (timedOut ? "Time is up. " : "") + "Your score: " + right + " / " + mcqs.length +
        " (" + pct + "%)</h3><p>" + (pct >= 70 ? "That is a pass-level score. Review every wrong answer below anyway."
          : "Below the level you want on exam day. Re-read the chapters for your weakest sections, then retake.") +
        "</p><table><thead><tr><th>Exam section</th><th>Score</th><th>%</th></tr></thead><tbody>" + rows + "</tbody></table>";
      bar.parentNode.insertBefore(sum, bar.nextSibling);
      try { localStorage.setItem("bookmock:" + location.pathname, JSON.stringify({ right: right, total: mcqs.length, at: Date.now() })); } catch (e) {}
      sum.scrollIntoView({ behavior: "smooth" });
    }
  }

  function fmt(s) {
    s = Math.max(0, s);
    var h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), x = s % 60;
    return (h ? h + ":" : "") + String(m).padStart(2, "0") + ":" + String(x).padStart(2, "0");
  }

  function init() {
    var isPrint = /print_page/.test(location.pathname);
    if (isPrint) {
      // In the printable book every answer is expanded.
      document.querySelectorAll("details").forEach(function (d) { d.open = true; });
      return;
    }
    document.querySelectorAll(".mock-exam").forEach(initMock);
    document.querySelectorAll(".mcq").forEach(function (m) {
      if (!m.closest(".mock-exam")) initPractice(m);
    });
  }

  window.BOOK_SECTIONS = {
    "1": "1 · Developing code (23%)", "2": "2 · Ingestion (12%)", "3": "3 · Manipulation (12%)",
    "4": "4 · Monitoring (10%)", "5": "5 · Cost & performance (15%)", "6": "6 · Security (8%)",
    "7": "7 · Governance (5%)", "8": "8 · Debug & deploy (10%)", "9": "9 · Modeling (5%)"
  };

  if (window.document$ && window.document$.subscribe) {
    window.document$.subscribe(init);
  } else {
    document.addEventListener("DOMContentLoaded", init);
  }
})();
