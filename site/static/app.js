const one = (selector, root = document) => root.querySelector(selector);
const all = (selector) => [...document.querySelectorAll(selector)];

const menu = one("aside details");
if (menu) {
  const narrow = matchMedia("(max-width: 850px)");
  const resize = () => {
    menu.open = !narrow.matches;
  };
  narrow.addEventListener("change", resize);
  resize();
}

for (const pre of all("pre")) {
  pre.tabIndex = 0;
  if (!navigator.clipboard) break;
  const wrapper = document.createElement("div");
  wrapper.className = "code";
  const copy = document.createElement("button");
  copy.className = "copy";
  copy.textContent = "Copy";
  copy.setAttribute("aria-live", "polite");
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(pre.textContent.trimEnd());
      copy.textContent = "Copied";
    } catch {
      copy.textContent = "Select text to copy";
    }
    setTimeout(() => {
      copy.textContent = "Copy";
    }, 1800);
  };
  pre.before(wrapper);
  wrapper.append(pre, copy);
}

const options = all("[data-panel]");
function showPanel(selected) {
  for (const link of options) {
    const panel = document.getElementById(link.dataset.panel);
    panel.hidden = link !== selected;
    if (panel.hidden) link.removeAttribute("aria-current");
    else link.setAttribute("aria-current", "true");
  }
}
options.forEach(
  (link) =>
    (link.onclick = (event) => {
      event.preventDefault();
      showPanel(link);
    }),
);
showPanel(options.find((link) => link.hash === location.hash) || options[0]);

const headings = all(".prose h2");
if (headings.length && "IntersectionObserver" in window) {
  const observer = new IntersectionObserver(
    () => {
      const current = headings
        .filter((h) => h.getBoundingClientRect().top < innerHeight * 0.4)
        .pop();
      for (const link of all(".toc a")) {
        if (current && link.hash === "#" + current.id)
          link.setAttribute("aria-current", "location");
        else link.removeAttribute("aria-current");
      }
    },
    { rootMargin: "0px 0px -60%" },
  );
  headings.forEach((h) => observer.observe(h));
}

const finder = one("#finder");
const field = one("input", finder);
const hits = one("#hits");
const statusLine = one("[role=status]", finder);
const button = one("#search");
let index;
function search() {
  if (!index) return;
  const words = field.value.trim().toLowerCase().split(/\s+/).filter(Boolean);
  const matches = index
    .map((doc) => {
      const title = doc.title.toLowerCase();
      const body = (doc.description + " " + doc.body).toLowerCase();
      const score = words.map((w) =>
        title.includes(w) ? 5 : body.includes(w) ? 1 : 0,
      );
      return {
        doc,
        rank: score.includes(0) ? -1 : score.reduce((a, b) => a + b, 0),
      };
    })
    .filter((m) => m.rank >= 0)
    .sort((a, b) => b.rank - a.rank);
  hits.replaceChildren();
  statusLine.textContent = matches.length
    ? words.length
      ? matches.length + " matching guides"
      : "Browse guides"
    : "No results. Try a function name or a shorter query.";
  for (const { doc } of matches) {
    const a = document.createElement("a");
    a.href = doc.url;
    a.textContent = doc.title;
    const excerpt = document.createElement("small");
    const start = words.length ? doc.body.toLowerCase().indexOf(words[0]) : -1;
    excerpt.textContent =
      start < 0
        ? doc.description
        : (start > 40 ? "…" : "") +
          doc.body.slice(Math.max(0, start - 40), start + 110) +
          "…";
    a.append(excerpt);
    hits.append(a);
  }
}
button.hidden = false;
button.onclick = async () => {
  finder.showModal();
  field.select();
  if (!index) {
    statusLine.textContent = "Loading guides…";
    try {
      const response = await fetch(button.dataset.index);
      if (!response.ok) throw Error();
      index = await response.json();
    } catch {
      statusLine.textContent =
        "Search is unavailable. Use the Docs link to browse guides.";
      return;
    }
  }
  search();
};
field.oninput = search;
finder.addEventListener("click", (e) => {
  if (e.target.closest("a")) finder.close();
});
document.addEventListener("keydown", (event) => {
  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
    event.preventDefault();
    if (!finder.open) button.click();
  }
  if (!finder.open) return;
  const links = [field, ...hits.children];
  const pos = links.indexOf(document.activeElement);
  if (event.key === "Enter" && pos === 0) {
    event.preventDefault();
    links[1]?.click();
  }
  if (pos >= 0 && ["ArrowUp", "ArrowDown"].includes(event.key)) {
    event.preventDefault();
    links[
      (pos + (event.key === "ArrowUp" ? -1 : 1) + links.length) % links.length
    ].focus();
  }
});
