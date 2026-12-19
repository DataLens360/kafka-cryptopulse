/* Tiny canvas charts (no dependencies): candlesticks + volume, and a line chart. Hover shows a tooltip. */
(function () {
  const css = (n) => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
  const tip = () => document.getElementById("tip");

  function setup(canvas) {
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.clientWidth, h = parseInt(canvas.getAttribute("height"), 10);
    canvas.width = w * dpr; canvas.height = h * dpr;
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, w, h };
  }
  function niceFmt(v) {
    const a = Math.abs(v);
    if (a >= 1000) return v.toLocaleString(undefined, { maximumFractionDigits: 2 });
    if (a >= 1) return v.toFixed(3);
    return v.toPrecision(4);
  }
  const hhmm = (t) => new Date(t).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: undefined });
  function showTip(html, x, y) {
    const t = tip(); t.innerHTML = html; t.hidden = false;
    const r = t.getBoundingClientRect();
    t.style.left = Math.min(x + 14, window.innerWidth - r.width - 8) + "px";
    t.style.top = Math.max(8, y - r.height - 10) + "px";
  }
  const hideTip = () => { tip().hidden = true; };

  function empty(canvas, text) {
    const { ctx, w, h } = setup(canvas);
    ctx.clearRect(0, 0, w, h);
    ctx.fillStyle = css("--text2"); ctx.font = "13px system-ui"; ctx.textAlign = "center";
    ctx.fillText(text, w / 2, h / 2);
    canvas.onmousemove = canvas.onmouseleave = null;
  }

  /* data: [{t, o, h, l, c, v, n}] oldest first */
  function candles(canvas, data) {
    if (!data.length) return empty(canvas, "No candles yet. Waiting for trades to be stored.");
    let hover = -1;
    const draw = () => {
      const { ctx, w, h } = setup(canvas);
      const padL = 8, padR = 64, padT = 8, padB = 22, volH = 56, gap = 10;
      const pw = w - padL - padR, ph = h - padT - padB - volH - gap;
      const lo = Math.min(...data.map((d) => d.l)), hi = Math.max(...data.map((d) => d.h));
      const span = hi - lo || hi * 0.001 || 1;
      const y = (p) => padT + ph - ((p - lo) / span) * ph;
      const vmax = Math.max(...data.map((d) => d.v)) || 1;
      const step = pw / data.length, bw = Math.max(2, Math.min(14, step * 0.65));
      const x = (i) => padL + step * i + step / 2;
      ctx.clearRect(0, 0, w, h);
      ctx.strokeStyle = css("--grid"); ctx.fillStyle = css("--text2"); ctx.font = "11px system-ui"; ctx.lineWidth = 1;
      ctx.textAlign = "left";
      for (let g = 0; g <= 4; g++) {
        const gy = padT + (ph * g) / 4, val = hi - (span * g) / 4;
        ctx.beginPath(); ctx.moveTo(padL, gy + 0.5); ctx.lineTo(padL + pw, gy + 0.5); ctx.stroke();
        ctx.fillText(niceFmt(val), padL + pw + 6, gy + 4);
      }
      const up = css("--up"), down = css("--down");
      data.forEach((d, i) => {
        const col = d.c >= d.o ? up : down, cx = x(i);
        ctx.strokeStyle = col; ctx.fillStyle = col; ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(cx + 0.5, y(d.h)); ctx.lineTo(cx + 0.5, y(d.l)); ctx.stroke();
        const top = y(Math.max(d.o, d.c)), bh = Math.max(1, Math.abs(y(d.o) - y(d.c)));
        ctx.fillRect(cx - bw / 2, top, bw, bh);
        const vh = (d.v / vmax) * volH;
        ctx.globalAlpha = 0.45;
        ctx.fillRect(cx - bw / 2, padT + ph + gap + volH - vh, bw, vh);
        ctx.globalAlpha = 1;
      });
      ctx.fillStyle = css("--text2"); ctx.textAlign = "center";
      const labels = Math.max(2, Math.min(6, data.length, Math.floor(pw / 95)));
      for (let k = 0; k < labels; k++) {
        const i = Math.round(((data.length - 1) * k) / Math.max(1, labels - 1));
        ctx.fillText(hhmm(data[i].t), Math.min(w - padR - 20, Math.max(padL + 24, x(i))), h - 6);
      }
      ctx.textAlign = "left"; ctx.fillText("volume", padL, padT + ph + gap + 10);
      if (hover >= 0) {
        ctx.strokeStyle = css("--text2"); ctx.setLineDash([3, 3]);
        ctx.beginPath(); ctx.moveTo(x(hover) + 0.5, padT); ctx.lineTo(x(hover) + 0.5, padT + ph + gap + volH); ctx.stroke();
        ctx.setLineDash([]);
      }
      draw.geom = { padL, pw, step };
    };
    draw();
    canvas.onmousemove = (e) => {
      const r = canvas.getBoundingClientRect(), g = draw.geom;
      const i = Math.floor((e.clientX - r.left - g.padL) / g.step);
      if (i < 0 || i >= data.length) { hover = -1; draw(); return hideTip(); }
      hover = i; draw();
      const d = data[i];
      showTip(`<b>${new Date(d.t).toLocaleString()}</b><br>open ${niceFmt(d.o)} · close ${niceFmt(d.c)} (${d.c >= d.o ? "up" : "down"})<br>high ${niceFmt(d.h)} · low ${niceFmt(d.l)}<br>volume ${niceFmt(d.v)} · ${d.n} trades`, e.clientX, e.clientY);
    };
    canvas.onmouseleave = () => { hover = -1; draw(); hideTip(); };
    window.addEventListener("resize", draw, { passive: true });
  }

  /* points: [{t, v}] oldest first; color: css var name */
  function line(canvas, points, color, label) {
    const pts = points.filter((p) => p.v !== null && !Number.isNaN(p.v));
    if (pts.length < 2) return empty(canvas, "Waiting for metrics windows…");
    let hover = -1;
    const draw = () => {
      const { ctx, w, h } = setup(canvas);
      const padL = 8, padR = 64, padT = 8, padB = 20;
      const pw = w - padL - padR, ph = h - padT - padB;
      let lo = Math.min(...pts.map((p) => p.v)), hi = Math.max(...pts.map((p) => p.v));
      if (hi === lo) { hi += Math.abs(hi) * 0.001 || 1; lo -= Math.abs(lo) * 0.001 || 1; }
      const x = (i) => padL + (pw * i) / (pts.length - 1), y = (v) => padT + ph - ((v - lo) / (hi - lo)) * ph;
      ctx.clearRect(0, 0, w, h);
      ctx.strokeStyle = css("--grid"); ctx.fillStyle = css("--text2"); ctx.font = "11px system-ui"; ctx.lineWidth = 1; ctx.textAlign = "left";
      for (let g = 0; g <= 3; g++) {
        const gy = padT + (ph * g) / 3;
        ctx.beginPath(); ctx.moveTo(padL, gy + 0.5); ctx.lineTo(padL + pw, gy + 0.5); ctx.stroke();
        ctx.fillText(niceFmt(hi - ((hi - lo) * g) / 3), padL + pw + 6, gy + 4);
      }
      ctx.strokeStyle = css(color); ctx.lineWidth = 2; ctx.lineJoin = "round"; ctx.beginPath();
      pts.forEach((p, i) => (i ? ctx.lineTo(x(i), y(p.v)) : ctx.moveTo(x(i), y(p.v)))); ctx.stroke();
      ctx.fillStyle = css("--text2"); ctx.textAlign = "center";
      [0, Math.floor(pts.length / 2), pts.length - 1].forEach((i) => ctx.fillText(hhmm(pts[i].t), Math.min(w - 20, Math.max(20, x(i))), h - 5));
      if (hover >= 0) {
        ctx.strokeStyle = css("--text2"); ctx.lineWidth = 1; ctx.setLineDash([3, 3]);
        ctx.beginPath(); ctx.moveTo(x(hover) + 0.5, padT); ctx.lineTo(x(hover) + 0.5, padT + ph); ctx.stroke(); ctx.setLineDash([]);
        ctx.fillStyle = css(color); ctx.strokeStyle = css("--surface"); ctx.lineWidth = 2;
        ctx.beginPath(); ctx.arc(x(hover), y(pts[hover].v), 4, 0, 7); ctx.fill(); ctx.stroke();
      }
      draw.geom = { padL, pw };
    };
    draw();
    canvas.onmousemove = (e) => {
      const r = canvas.getBoundingClientRect(), g = draw.geom;
      const i = Math.round(((e.clientX - r.left - g.padL) / g.pw) * (pts.length - 1));
      if (i < 0 || i >= pts.length) { hover = -1; draw(); return hideTip(); }
      hover = i; draw();
      showTip(`<b>${new Date(pts[i].t).toLocaleTimeString()}</b><br>${label} ${niceFmt(pts[i].v)}`, e.clientX, e.clientY);
    };
    canvas.onmouseleave = () => { hover = -1; draw(); hideTip(); };
    window.addEventListener("resize", draw, { passive: true });
  }

  window.Charts = { candles, line, niceFmt };
})();
