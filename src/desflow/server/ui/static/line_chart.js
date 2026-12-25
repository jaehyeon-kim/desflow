// One reading over simulation time, with a line for each change of a parameter.
// chart.py gives the points and the changes, and desflow.css draws them.
const LEFT = 46, RIGHT = 12, TOP = 10, BOTTOM = 22;
const NEAR = 6; // pixels from a change at which the pointer shows it

function roundUp(top) {
  const unit = 10 ** Math.floor(Math.log10(top));
  return [1, 2, 4, 5, 10].map((one) => one * unit).find((one) => one >= top * 0.999);
}
function short(value) {
  if (Math.abs(value) >= 1000) return value.toLocaleString("en", { maximumFractionDigits: 0 });
  return String(Number(value.toPrecision(3)));
}
function clock(seconds) {
  const units = [[86400, "d"], [3600, "h"], [60, "min"], [1, "s"]];
  if (seconds < 60) return `${short(seconds)} s`;
  const at = units.findIndex(([size]) => seconds >= size);
  const [size, name] = units[at], [smaller, next] = units[at + 1];
  const rest = Math.round((seconds % size) / smaller);
  return rest && rest * smaller < size ? `${Math.floor(seconds / size)} ${name} ${rest} ${next}` : `${Math.round(seconds / size)} ${name}`;
}

export default {
  template: `
    <figure class="df-chart">
      <figcaption><b>{{ title }}</b><span>{{ shown }}</span></figcaption>
      <div ref="box" class="df-plot" @pointermove="point" @pointerleave="at = null">
        <svg v-if="drawn" :width="width" :height="height" role="img" :aria-label="title + ', now ' + shown">
          <g v-for="tick in ticks" :key="tick">
            <line class="df-grid" :x1="left" :x2="width - right" :y1="y(tick)" :y2="y(tick)"/>
            <text class="df-axis" :x="left - 7" :y="y(tick) + 4" text-anchor="end">{{ short(tick) }}</text>
          </g>
          <text v-for="(time, index) in times" :key="index" class="df-axis" :x="x(time)" :y="height - 5"
                :text-anchor="index === times.length - 1 ? 'end' : index ? 'middle' : 'start'">{{ clock(time) }}</text>
          <path class="df-area" :d="area"/>
          <path class="df-line" :d="line"/>
          <line v-for="(mark, index) in marksShown" :key="'m' + index" class="df-mark"
                :x1="x(mark.at)" :x2="x(mark.at)" :y1="top" :y2="height - bottom"/>
          <g v-if="at"><line class="df-cross" :x1="x(at[0])" :x2="x(at[0])" :y1="top" :y2="height - bottom"/>
            <circle class="df-dot" :cx="x(at[0])" :cy="y(at[1])" r="4"/></g>
        </svg>
        <div v-else class="df-soft df-small">No readings yet</div>
        <div v-if="at" class="df-tip" :style="{ left: tipLeft + 'px' }">
          <b>{{ words(at[1]) }}</b><span>{{ clock(at[0]) }}</span><span v-for="text in near" :key="text">{{ text }}</span>
        </div>
      </div>
    </figure>`,
  props: { title: String, unit: String, step: Boolean, points: Array, marks: Array },
  data() {
    return { now: this.points || [], changes: this.marks || [], width: 0, height: 0, at: null, near: [], left: LEFT, right: RIGHT, top: TOP, bottom: BOTTOM };
  },
  computed: {
    drawn() {
      return this.width > 0 && this.now.length > 0;
    },
    range() {
      const first = this.now[0][0], last = this.now[this.now.length - 1][0];
      return [first, last > first ? last : first + 1];
    },
    most() {
      const top = Math.max(...this.now.map((point) => point[1]));
      if (this.unit === "%" && top <= 100) return 100;
      return top > 0 ? roundUp(top) : 1;
    },
    least() {
      const low = Math.min(...this.now.map((point) => point[1]));
      return low < 0 ? -roundUp(-low) : 0;
    },
    ticks() {
      return [this.least, (this.least + this.most) / 2, this.most];
    },
    times() {
      const [first, last] = this.range;
      return this.now.length > 1 ? [0, 1 / 3, 2 / 3, 1].map((share) => first + share * (last - first)) : [first];
    },
    line() {
      let d = "";
      this.now.forEach(([time, value], index) => {
        const x = this.x(time).toFixed(1), y = this.y(value).toFixed(1);
        d += index === 0 ? `M${x},${y}` : this.step ? `H${x}V${y}` : `L${x},${y}`;
      });
      return d;
    },
    area() {
      const base = this.y(Math.max(this.least, 0));
      return `${this.line}L${this.x(this.now[this.now.length - 1][0])},${base}L${this.x(this.now[0][0])},${base}Z`;
    },
    marksShown() {
      const [first, last] = this.range;
      return this.changes.filter((mark) => mark.at >= first && mark.at <= last);
    },
    shown() {
      return this.now.length ? this.words(this.now[this.now.length - 1][1]) : "";
    },
    tipLeft() {
      return Math.min(Math.max(this.x(this.at[0]), 90), this.width - 90);
    },
  },
  watch: {
    points(points) {
      this.now = points || [];
    },
    marks(marks) {
      this.changes = marks || [];
    },
  },
  mounted() {
    this.sizes = new ResizeObserver(() => {
      this.width = this.$refs.box.clientWidth;
      this.height = this.$refs.box.clientHeight;
    });
    this.sizes.observe(this.$refs.box);
  },
  unmounted() {
    this.sizes.disconnect();
  },
  methods: {
    clock,
    short,
    // Called from Python when the run has new readings
    show(points, marks) {
      this.now = points;
      this.changes = marks;
      if (this.at && !points.length) this.at = null;
    },
    words(value) {
      return `${short(value)}${this.unit === "%" ? "%" : this.unit ? " " + this.unit : ""}`;
    },
    x(time) {
      const [first, last] = this.range;
      return LEFT + ((time - first) / (last - first)) * (this.width - LEFT - RIGHT);
    },
    y(value) {
      return this.height - BOTTOM - ((value - this.least) / (this.most - this.least)) * (this.height - TOP - BOTTOM);
    },
    point(event) {
      if (!this.drawn) return;
      const at = event.clientX - this.$refs.box.getBoundingClientRect().left;
      this.at = this.now.reduce((best, one) => (Math.abs(this.x(one[0]) - at) < Math.abs(this.x(best[0]) - at) ? one : best));
      this.near = this.marksShown.filter((mark) => Math.abs(this.x(mark.at) - at) <= NEAR).map((mark) => mark.text);
    },
  },
};
