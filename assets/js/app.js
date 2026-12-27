import "phoenix_html"
import { Socket } from "phoenix"
import { LiveSocket } from "phoenix_live_view"
import cytoscape from "../vendor/cytoscape.min.js"

const csrfToken = document.querySelector("meta[name='csrf-token']").getAttribute("content")

const Hooks = {}

Hooks.ThemeToggle = {
  mounted() {
    this.sync()
    this.el.addEventListener("click", () => {
      const next = currentTheme() === "dark" ? "light" : "dark"
      try {
        localStorage.setItem("kylix-theme", next)
      } catch (_e) {}
      document.documentElement.setAttribute("data-theme", next)
      this.sync()
    })
  },
  sync() {
    const theme = currentTheme()
    this.el.setAttribute("aria-pressed", theme === "dark" ? "true" : "false")
    const label = this.el.querySelector("[data-theme-label]")
    if (label) label.textContent = theme === "dark" ? "Dark" : "Light"
  }
}

Hooks.LineageGraph = {
  mounted() {
    this.cy = null
    this.renderGraph(readGraph(this.el))
    this.handleEvent("graph:update", (payload) => this.renderGraph(payload))
    const search = document.getElementById("graphSearch")
    if (search) {
      search.addEventListener("input", () => this.applySearch(search.value))
    }
  },
  destroyed() {
    if (this.cy) this.cy.destroy()
  },
  renderGraph(payload) {
    const nodes = (payload.nodes || []).map((node) => ({
      data: { id: node.id, label: shortLabel(node.label), kind: node.kind }
    }))
    const edges = (payload.edges || []).map((edge) => ({
      data: {
        id: "e" + edge.id,
        source: edge.source,
        target: edge.target,
        label: edge.predicate
      }
    }))

    if (this.cy) this.cy.destroy()

    this.cy = cytoscape({
      container: this.el,
      elements: nodes.concat(edges),
      style: graphStyle(),
      layout: { name: "cose", animate: false, padding: 36, nodeRepulsion: 12000, idealEdgeLength: 90 }
    })

    const search = document.getElementById("graphSearch")
    if (search && search.value) this.applySearch(search.value)
  },
  applySearch(raw) {
    if (!this.cy) return
    const query = (raw || "").trim().toLowerCase()
    this.cy.elements().removeClass("dim hit")
    if (!query) return
    this.cy.elements().forEach((ele) => {
      const hay = [ele.id(), ele.data("label"), ele.data("kind"), ele.data("source"), ele.data("target")]
        .filter(Boolean)
        .join(" ")
        .toLowerCase()
      if (hay.indexOf(query) === -1) ele.addClass("dim")
      else ele.addClass("hit")
    })
  }
}

function currentTheme() {
  return document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light"
}

function readGraph(el) {
  try {
    return JSON.parse(el.dataset.graph || "{\"nodes\":[],\"edges\":[]}")
  } catch (_e) {
    return { nodes: [], edges: [] }
  }
}

function shortLabel(label) {
  if (!label) return ""
  return label.length > 22 ? label.slice(0, 20) + "…" : label
}

function graphStyle() {
  const styles = getComputedStyle(document.documentElement)
  const ink = styles.getPropertyValue("--ink").trim()
  const muted = styles.getPropertyValue("--ink-soft").trim()
  return [
    {
      selector: "node",
      style: {
        label: "data(label)",
        color: ink,
        "font-size": 10,
        "text-valign": "bottom",
        "text-margin-y": 4,
        "text-outline-width": 2,
        "text-outline-color": styles.getPropertyValue("--bg").trim(),
        "background-color": styles.getPropertyValue("--resource").trim(),
        width: 28,
        height: 28
      }
    },
    { selector: "node[kind = 'entity']", style: { "background-color": styles.getPropertyValue("--entity").trim() } },
    { selector: "node[kind = 'activity']", style: { "background-color": styles.getPropertyValue("--activity").trim() } },
    { selector: "node[kind = 'agent']", style: { "background-color": styles.getPropertyValue("--agent").trim() } },
    { selector: "node[kind = 'gs1']", style: { "background-color": styles.getPropertyValue("--gs1").trim() } },
    {
      selector: "edge",
      style: {
        label: "data(label)",
        color: muted,
        "font-size": 8,
        "text-outline-width": 2,
        "text-outline-color": styles.getPropertyValue("--bg").trim(),
        "text-rotation": "autorotate",
        width: 1.5,
        "curve-style": "bezier",
        "target-arrow-shape": "triangle",
        "line-color": muted,
        "target-arrow-color": muted
      }
    },
    { selector: ".dim", style: { opacity: 0.18 } },
    { selector: ".hit", style: { "border-width": 3, "border-color": styles.getPropertyValue("--accent").trim() } }
  ]
}

const liveSocket = new LiveSocket("/live", Socket, {
  params: { _csrf_token: csrfToken },
  hooks: Hooks
})

liveSocket.connect()
window.liveSocket = liveSocket
