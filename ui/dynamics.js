(() => {
  const appearance = window.zrouterAppearance;
  const spring = "cubic-bezier(.34, 1.56, .64, 1)";
  const ease = "cubic-bezier(.22, 1, .36, 1)";
  const animate = (node, frames, duration = 250, easing = ease) =>
    !appearance.reduced() && node?.animate?.(frames, { duration, easing });
  const values = new WeakMap();
  function number(node, target, format) {
    if (!node) return;
    let entry = values.get(node);
    if (!entry) {
      entry = {value: target, target, frame: 0};
      values.set(node, entry);
      node.textContent = format(target);
      return;
    }
    if (entry.target === target && !appearance.reduced()) return;
    cancelAnimationFrame(entry.frame);
    entry.target = target;
    const start = performance.now();
    const from = entry.value;
    function tick(time) {
      const progress = appearance.reduced() ? 1 : Math.min(1, (time - start) / 380);
      entry.value = from + (target - from) * (1 - (1 - progress) ** 3);
      node.textContent = format(entry.value);
      if (progress < 1 && node.isConnected) entry.frame = requestAnimationFrame(tick);
    }
    tick(start);
  }
  function moveIndicator(group) {
    const button = group?.querySelector('[aria-pressed="true"]');
    const marker = group?.querySelector(".segment-indicator");
    if (!button || !marker || !button.offsetWidth) return;
    // Scale a fixed-size layer so indicator size and position both animate via transform.
    marker.style.transform = `translateX(${button.offsetLeft}px) scale(${button.offsetWidth / 120}, 1)`;
  }
  function enterPage(container) {
    if (appearance.reduced()) return;
    const cards = [...container.querySelectorAll(":scope > .card, :scope > .dash-columns > .card")];
    cards.forEach((node, index) => node.animate?.(
      [{opacity: .05, transform: "translateY(12px) scale(.986)"}, {opacity: 1, transform: "none"}],
      {duration: 315, delay: Math.min(index, 7) * 35, easing: spring, fill: "backwards"}
    ));
  }
  function pulse(node) {
    if (!node || appearance.reduced()) return;
    node.classList.remove("traffic-pulse");
    requestAnimationFrame(() => {
      if (!node.isConnected) return;
      node.classList.add("traffic-pulse");
      node.addEventListener("animationend", (event) => {
        if (event.animationName === "traffic-pulse") node.classList.remove("traffic-pulse");
      }, { once: true });
    });
  }
  document.addEventListener("click", (event) => {
    const button = event.target.closest("button.primary:enabled");
    if (!button || appearance.reduced()) return;
    const bounds = button.getBoundingClientRect();
    const ripple = document.createElement("span");
    ripple.className = "button-ripple";
    ripple.style.left = (event.detail ? event.clientX - bounds.left : bounds.width / 2) + "px";
    ripple.style.top = (event.detail ? event.clientY - bounds.top : bounds.height / 2) + "px";
    button.append(ripple);
    animate(ripple, [{opacity: .6, transform: "translate(-50%, -50%) scale(.05)"}, {opacity: 0, transform: "translate(-50%, -50%) scale(1.25)"}], 450)?.finished.then(() => ripple.remove(), () => ripple.remove());
    setTimeout(() => ripple.remove(), 500);
  }, true);
  window.zrouterDynamics = { animate, number, hasNumber: (node) => values.has(node), moveIndicator, enterPage, pulse, spring };
})();
