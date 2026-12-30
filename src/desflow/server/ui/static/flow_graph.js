// The graph of a model: the flow from left to right, each resource below its task.
// graph.py makes the nodes, the edges and the values, and desflow.css draws them.
// flow_player.js plays a run that has ended on it.
import { Graph, layout } from "dagre";
import { Player, clock, speedName } from "flow_player";

// [width, height] of a node by kind, and the smaller ones of a model above 12 nodes
const FULL = { resource: [212, 118], other: [176, 78], end: [152, 66] };
const COMPACT = { resource: [178, 62], other: [150, 40], end: [140, 40] };
const MANY_NODES = 12;
const SMALLEST_START = 0.8; // below it, the names are too small to read
const MOST_MARKS = 24;
const MOST_UNITS = 16;
const BAR = 52; // the height of the player's controls
const TOLD_EVERY = 100; // milliseconds between two updates of the values in the nodes
const isFlow = (edge) => edge.kind === "next" || edge.kind === "spawn";

export default {
  template: `
    <div ref="box" :class="['df-graph', { 'df-dim': lit, 'df-moving': moving, 'df-compact': compact, 'df-played': played }]"
         role="group" aria-label="The model as a graph"
         @wheel="wheel" @pointerdown="press" @scroll="unscroll" @pointermove="point" @pointerleave="tip = null">
      <div class="df-world" :style="worldStyle">
        <svg :width="size.width" :height="size.height" aria-hidden="true">
          <defs>
            <marker v-for="name in ['df-arrow', 'df-arrow-lit']" :key="name" :id="name" viewBox="0 0 8 8"
                    refX="7" refY="4" markerWidth="9" markerHeight="9" markerUnits="userSpaceOnUse"
                    orient="auto-start-reverse">
              <path d="M0 0.5L7.5 4L0 7.5z" :fill="name === 'df-arrow' ? 'var(--edge)' : 'var(--accent)'"/>
            </marker>
          </defs>
          <path v-for="edge in lines" :key="edge.index" :d="edge.d"
                :class="['df-edge', { 'df-dashed': !edge.flow, 'df-lit': isLit('edges', edge.index) }]"
                :marker-start="edge.backwards ? arrow(edge) : null"
                :marker-end="edge.backwards ? null : arrow(edge)"/>
        </svg>
        <span v-for="edge in shares" :key="edge.index" :class="['df-share', { 'df-lit': isLit('edges', edge.index) }]"
              :style="{ left: edge.x + 'px', top: edge.y + 'px' }">{{ edge.share }}</span>
        <button v-for="node in placed" :key="node.id" type="button" :title="node.label"
                :class="['df-node', 'df-' + node.kind, { 'df-lit': isLit('nodes', node.id), 'df-selected': chosen === node.id }]"
                :style="node.style" :aria-pressed="String(chosen === node.id)" :aria-label="spoken(node)"
                @pointerenter="light(node.id)" @pointerleave="light(null)"
                @focus="focused(node, $event)" @blur="light(null)" @click="click(node.id, $event)">
          <span class="df-node-head">
            <span class="df-icon"></span><b>{{ node.label }}</b>
            <span v-if="value(node).state" :class="['df-tag', 'df-' + value(node).tone]">{{ value(node).state }}</span>
          </span>
          <template v-if="node.kind === 'resource'">
            <span class="df-line-up"><i v-for="mark in marks(node)" :key="mark"></i></span>
            <span class="df-units"><i v-for="unit in units(node)" :key="unit" :class="{ 'df-busy': unit <= busy(node) }"></i></span>
          </template>
          <span v-if="value(node).line" class="df-node-line">{{ value(node).line }}</span>
        </button>
      </div>
      <canvas v-show="played" ref="dots" class="df-dots" aria-hidden="true"></canvas>
      <span v-if="tip" class="df-tip df-dot-tip" :style="{ left: tip.x + 'px', top: tip.y + 'px' }">{{ tip.text }}</span>
      <div class="df-key" aria-hidden="true">
        <span><i></i>flow</span><span v-if="hasDashed"><i class="df-dashed"></i>uses</span>
        <template v-if="played && arrivals.length > 1">
          <span v-for="(name, i) in arrivals" :key="name"><b :class="'df-colour' + (i % 4)"></b>{{ name }}</span>
        </template>
      </div>
      <button v-if="playable && !played" type="button" class="df-play-run" :disabled="loading" @click="want">
        <span class="df-icon"></span>{{ loading ? "Loading" : "Play the run" }}
      </button>
      <div v-if="played" class="df-player" role="group" aria-label="Player">
        <button type="button" :class="['df-play', { 'df-going': going }]" :aria-label="going ? 'Pause' : 'Play'" @click="toggle">
          <span class="df-icon"></span>
        </button>
        <input type="range" min="0" max="1000" step="1" :value="share" aria-label="Time of the run"
               :aria-valuetext="time" :style="{ '--share': share / 10 + '%' }" @input="seek($event.target.value)">
        <span class="df-time">{{ time }} <span>of {{ length }}{{ partial ? ", the first part of the run" : "" }}</span></span>
        <select v-model.number="speed" aria-label="Speed">
          <option v-for="one in speeds" :key="one" :value="one">{{ speedOf(one) }}</option>
        </select>
        <button type="button" aria-label="Close the player" @click="closePlayer">&times;</button>
      </div>
      <svg v-if="!allSeen" class="df-map" :viewBox="'0 0 ' + size.width + ' ' + size.height" aria-hidden="true">
        <rect v-for="node in placed" :key="node.id" :x="node.x" :y="node.y" :width="node.width" :height="node.height" rx="8"/>
        <rect class="df-seen" :x="seen.x" :y="seen.y" :width="seen.width" :height="seen.height"/>
      </svg>
      <div class="df-tools">
        <button type="button" aria-label="Zoom out" @click="zoom(0.8)">&minus;</button>
        <span>{{ Math.round(view.k * 100) }}%</span>
        <button type="button" aria-label="Zoom in" @click="zoom(1.25)">+</button>
        <button type="button" @click="fit(); touched = true">Fit</button>
      </div>
    </div>`,
  props: { nodes: Array, edges: Array, values: Object, selected: String, playable: Boolean },
  emits: ["choose", "want", "played"],
  data() {
    return {
      now: this.values || {},
      chosen: this.selected || null,
      lit: null,
      moving: false,
      touched: false,
      view: { x: 0, y: 0, k: 1 },
      seenSize: { width: 1, height: 1 },
      // The player: whether it is open and goes on, and what its controls show
      played: false,
      loading: false,
      going: false,
      share: 0,
      time: "",
      length: "",
      partial: false,
      speed: 1,
      speeds: [],
      arrivals: [],
      tip: null,
      ...this.place(),
    };
  },
  computed: {
    worldStyle() {
      const { x, y, k } = this.view;
      return { width: `${this.size.width}px`, height: `${this.size.height}px`, transform: `translate(${x}px, ${y}px) scale(${k})` };
    },
    shares() {
      return this.lines.filter((edge) => edge.share);
    },
    hasDashed() {
      return this.lines.some((edge) => !edge.flow);
    },
    seen() {
      const { x, y, k } = this.view;
      return { x: -x / k, y: -y / k, width: this.seenSize.width / k, height: this.seenSize.height / k };
    },
    allSeen() {
      return this.seen.width >= this.size.width && this.seen.height >= this.size.height;
    },
  },
  watch: {
    values(values) {
      this.show(values || {});
    },
    speed(speed) {
      if (this.player) this.player.speed = speed;
    },
    view() {
      if (this.played && !this.going) this.draw(null);
    },
  },
  mounted() {
    this.sizes = new ResizeObserver(() => {
      this.measure();
    });
    this.sizes.observe(this.$refs.box);
    // The dots take their colours from the page, which can change its theme
    this.themes = new MutationObserver(() => this.played && this.draw(null));
    this.themes.observe(document.body, { attributes: true, attributeFilter: ["class"] });
    addEventListener("pointermove", this.drag);
    addEventListener("pointerup", this.release);
    addEventListener("pointercancel", this.release);
    addEventListener("keydown", this.key);
  },
  unmounted() {
    cancelAnimationFrame(this.frame);
    this.sizes.disconnect();
    this.themes.disconnect();
    removeEventListener("pointermove", this.drag);
    removeEventListener("pointerup", this.release);
    removeEventListener("pointercancel", this.release);
    removeEventListener("keydown", this.key);
  },
  methods: {
    // Called from Python, each second on a run's page
    show(values) {
      this.still = values;
      if (!this.played) this.now = values;
    },

    // --- The player ---

    want() {
      this.loading = true;
      this.$emit("want");
    },
    // Called from Python with the record of the run, or with null when there is none
    play(record) {
      this.loading = false;
      if (!record) return;
      this.still = this.still || this.now;
      this.player = new Player(record, this.placed, this.lines, this.compact);
      this.calm = matchMedia("(prefers-reduced-motion: reduce)").matches;
      this.at = this.player.start;
      this.arrivals = this.player.arrivals;
      this.speeds = this.player.speeds;
      this.speed = this.player.speed;
      this.length = clock(this.player.end, this.player.end);
      this.partial = !record.complete;
      this.played = true;
      this.touched = false;
      this.$emit("played", true);
      this.measure();
      this.$nextTick(this.toggle);
    },
    closePlayer() {
      this.going = this.played = false;
      cancelAnimationFrame(this.frame);
      this.player = this.tip = null;
      this.now = this.still;
      this.$emit("played", false);
      this.measure();
    },
    toggle() {
      this.going = !this.going;
      cancelAnimationFrame(this.frame);
      if (!this.going) return;
      if (this.at >= this.player.end) this.at = this.player.start;
      this.before = performance.now();
      this.frame = requestAnimationFrame(this.tick);
    },
    tick(now) {
      // A page in the background gets no frames, and goes on where it was
      const seconds = Math.min((now - this.before) / 1000, 0.1);
      this.before = now;
      this.at = Math.min(this.at + seconds * this.speed, this.player.end);
      if (this.at >= this.player.end) this.going = false;
      this.draw(seconds);
      if (this.going) this.frame = requestAnimationFrame(this.tick);
    },
    seek(share) {
      const { start, end } = this.player;
      this.at = start + (share / 1000) * (end - start);
      this.told = 0;
      this.draw(null);
    },
    draw(seconds) {
      const { player, at } = this;
      player.draw(this.$refs.dots, this.view, at, this.calm ? null : seconds);
      const now = performance.now();
      if (this.going && now - (this.told || 0) < TOLD_EVERY) return;
      this.told = now;
      this.now = player.values(at);
      this.share = player.end > player.start ? (1000 * (at - player.start)) / (player.end - player.start) : 1000;
      this.time = clock(at, player.end);
      this.tell();
    },
    speedOf(speed) {
      return speedName(speed);
    },
    // Says which entity the pointer is at
    point(event) {
      if (!this.played) return;
      const box = this.$refs.box.getBoundingClientRect();
      this.pointer = { x: event.clientX - box.left, y: event.clientY - box.top };
      this.tell();
    },
    tell() {
      if (!this.pointer || !this.player) return;
      const { x, y } = this.pointer, { view } = this;
      const text = this.player.told((x - view.x) / view.k, (y - view.y) / view.k, this.at);
      this.tip = text && { x, y: y - 40, text };
    },

    // Where every node and edge is
    place() {
      if (!this.nodes.length) return { compact: false, size: { width: 1, height: 1 }, placed: [], lines: [] };
      const compact = this.nodes.length > MANY_NODES;
      const sizes = compact ? COMPACT : FULL;
      const graph = new Graph({ multigraph: true });
      graph.setGraph({ rankdir: "LR", align: "UL", nodesep: compact ? 18 : 28, ranksep: compact ? 48 : 76, marginx: 24, marginy: 24 });
      graph.setDefaultEdgeLabel(() => ({}));
      for (const node of this.nodes) {
        const [least, height] = sizes[node.kind === "resource" ? "resource" : ["arrival", "exit"].includes(node.kind) ? "end" : "other"];
        const width = Math.min(Math.max(least, node.label.length * 8 + (node.kind === "resource" ? 190 : 56)), 280);
        graph.setNode(node.id, { width, height });
      }
      // The edges to resources first: dagre then puts a resource below its task and
      // keeps the flow in one line
      for (const flow of [false, true])
        this.edges.forEach((edge, index) => {
          if (isFlow(edge) === flow) graph.setEdge(edge.source, edge.target, { weight: flow ? 3 : 1 }, String(index));
        });
      layout(graph);
      const { width, height } = graph.graph();
      const placed = this.nodes.map((node) => {
        const at = graph.node(node.id), x = at.x - at.width / 2, y = at.y - at.height / 2;
        return { ...node, x, y, width: at.width, height: at.height, style: { left: `${x}px`, top: `${y}px`, width: `${at.width}px`, height: `${at.height}px` } };
      });
      // In reading order, so the Tab key goes along the flow
      placed.sort((a, b) => a.x - b.x || a.y - b.y);
      const lines = this.edges.map((edge, index) => this.line(graph, edge, index));
      return { compact, size: { width: width || 1, height: height || 1 }, placed, lines };
    },
    line(graph, edge, index) {
      const from = graph.node(edge.source), to = graph.node(edge.target);
      const points = graph.edge(edge.source, edge.target, String(index)).points.map((point) => [point.x, point.y]);
      const backwards = edge.kind === "takes";
      if (from.x < to.x) {
        points[0] = [from.x + from.width / 2 + (backwards ? 2 : 0), from.y];
        points[points.length - 1] = [to.x - to.width / 2 - (backwards ? 0 : 2), to.y];
      }
      let d = `M${points[0]}`;
      for (let i = 1; i < points.length; i++) {
        const [x0, y0] = points[i - 1], [x1, y1] = points[i], middle = (x0 + x1) / 2;
        d += `C${middle},${y0} ${middle},${y1} ${x1},${y1}`;
      }
      const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
      path.setAttribute("d", d);
      const { x, y } = path.getPointAtLength(path.getTotalLength() / 2);
      // For the player, which moves entities along it
      const long = path.getTotalLength(), track = [];
      for (let i = 0; i <= 24; i++) {
        const at = path.getPointAtLength((long * i) / 24);
        track.push([at.x, at.y]);
      }
      return { index, d, x, y, track, flow: isFlow(edge), backwards, share: edge.share, source: edge.source, target: edge.target };
    },

    value(node) {
      return this.now[node.id] || {};
    },
    marks(node) {
      return Math.min(Math.ceil(this.value(node).queue || 0), MOST_MARKS);
    },
    units(node) {
      return Math.min(this.value(node).units || 0, MOST_UNITS);
    },
    busy(node) {
      const { units = 0, busy = 0 } = this.value(node);
      return units > MOST_UNITS ? Math.round((busy / units) * MOST_UNITS) : busy;
    },
    spoken(node) {
      const { state, line } = this.value(node);
      return [node.label, node.kind === "opaque" ? "code" : node.kind, state, line].filter(Boolean).join(", ");
    },

    // The way through a node: what comes before and after it, and what it uses
    related(id) {
      const nodes = new Set([id]), edges = new Set();
      const walk = (from, to) => {
        const met = new Set([id]), left = [id];
        while (left.length) {
          const at = left.pop();
          for (const edge of this.lines) {
            if (!edge.flow || edge[from] !== at) continue;
            edges.add(edge.index);
            nodes.add(edge[to]);
            if (!met.has(edge[to])) {
              met.add(edge[to]);
              left.push(edge[to]);
            }
          }
        }
      };
      walk("source", "target");
      walk("target", "source");
      for (const edge of this.lines)
        if (!edge.flow && (edge.source === id || edge.target === id)) {
          edges.add(edge.index);
          nodes.add(edge.source);
          nodes.add(edge.target);
        }
      return { nodes, edges };
    },
    light(id) {
      this.lit = id === null || this.moving ? null : this.related(id);
    },
    isLit(what, key) {
      return this.lit !== null && this.lit[what].has(key);
    },
    arrow(edge) {
      return this.isLit("edges", edge.index) ? "url(#df-arrow-lit)" : "url(#df-arrow)";
    },
    click(id, event) {
      // The browser also sends a click at the end of a drag; one from the keyboard has no detail
      if (this.dragged && event.detail > 0) return;
      this.choose(id === this.chosen ? null : id);
    },
    choose(id) {
      this.chosen = id;
      this.$emit("choose", id);
    },
    key(event) {
      if (event.key !== "Escape" || document.querySelector(".q-dialog")) return;
      this.light(null);
      if (this.chosen !== null) this.choose(null);
    },
    focused(node, event) {
      this.light(node.id);
      if (!event.target.matches(":focus-visible")) return;
      const { x, y, k } = this.view, { width, height } = this.seenSize, gap = 16;
      const inside = (at, long, full, part) => Math.min(Math.max(at, gap - part * k), full - gap - (part + long) * k);
      this.view = { k, x: inside(x, node.width, width, node.x), y: inside(y, node.height, height, node.y) };
      this.touched = true;
    },
    // A browser scrolls to a focused button, and the graph moves by its own view
    unscroll() {
      this.$refs.box.scrollLeft = this.$refs.box.scrollTop = 0;
    },

    measure() {
      const { clientWidth: width, clientHeight: height } = this.$refs.box;
      this.seenSize = { width, height: height - (this.played ? BAR : 0) };
      // The whole way of an entity is to be seen while the run plays
      if (!this.touched && width) this.played ? this.fit() : this.start();
      if (this.played) this.$nextTick(() => this.draw(null));
    },
    // A long model starts at its arrivals, large enough to read, and the overview shows the rest
    start() {
      this.fit();
      if (this.view.k >= SMALLEST_START || !this.placed.length) return;
      const k = SMALLEST_START, { height } = this.seenSize, first = this.placed[0].x;
      const rows = this.placed.filter((node) => node.x < first + 200).map((node) => node.y + node.height / 2);
      const middle = rows.reduce((sum, y) => sum + y, 0) / rows.length;
      const y = this.size.height * k < height ? (height - this.size.height * k) / 2 : height / 2 - middle * k;
      this.view = { x: 8, y, k };
    },
    fit() {
      const { width, height } = this.seenSize, { size } = this;
      const k = Math.min(1.25, (width - 24) / size.width, (height - 24) / size.height);
      this.view = { x: (width - size.width * k) / 2, y: (height - size.height * k) / 2, k };
    },
    zoom(by, x = this.seenSize.width / 2, y = this.seenSize.height / 2) {
      const { view } = this, k = Math.min(2.5, Math.max(0.15, view.k * by));
      this.view = { x: x - (x - view.x) * (k / view.k), y: y - (y - view.y) * (k / view.k), k };
      this.touched = true;
    },
    // The wheel alone scrolls the page. With Ctrl, Cmd or a pinch it zooms.
    wheel(event) {
      if (!event.ctrlKey && !event.metaKey) return;
      event.preventDefault();
      const at = this.$refs.box.getBoundingClientRect();
      this.zoom(Math.exp(-event.deltaY * 0.01), event.clientX - at.left, event.clientY - at.top);
    },
    press(event) {
      if (event.button !== 0 || event.target.closest(".df-tools, .df-player, .df-play-run")) return;
      this.dragged = false;
      this.from = { x: event.clientX, y: event.clientY, view: this.view };
    },
    drag(event) {
      if (!this.from) return;
      const x = event.clientX - this.from.x, y = event.clientY - this.from.y;
      if (!this.moving && Math.hypot(x, y) <= 4) return;
      this.lit = null;
      this.moving = this.dragged = this.touched = true;
      this.view = { ...this.view, x: this.from.view.x + x, y: this.from.view.y + y };
    },
    release() {
      this.from = null;
      this.moving = false;
    },
  },
};
