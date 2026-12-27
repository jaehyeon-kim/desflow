// Plays a run that has ended on the graph of its model. Where everything is at a time of
// the run is worked out from the record alone, so the time can also go back.
// flow_graph.js has the graph and the controls, and views.get_movements gives the record.

const TRAVEL = 0.65; // real seconds from one part of the model to the next
const STEP = 11; // between two waiting entities
const READABLE = 0.85; // below this zoom the entities are drawn larger
const SPEEDS = [0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200, 21600, 43200, 86400, 604800];
const KINDS = { resources: "resource", stores: "store", containers: "container" };
const COLOURS = ["--chart1", "--chart3", "--chart2", "--chart4"];

// How many entries of a sorted list are at most a value
function upTo(sorted, value) {
  let low = 0, high = sorted.length;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (sorted[middle] <= value) low = middle + 1;
    else high = middle;
  }
  return low;
}

const count = (value) => value.toLocaleString("en", { maximumFractionDigits: 1 });

// A time of the run, with tenths in a short one
export function clock(seconds, whole) {
  if (whole < 300) return `${seconds.toFixed(1)} s`;
  const all = Math.floor(seconds), days = Math.floor(all / 86400);
  const parts = [Math.floor(all / 3600) % 24, Math.floor(all / 60) % 60, all % 60];
  return (days ? `${days} d ` : "") + parts.map((part) => String(part).padStart(2, "0")).join(":");
}

export function speedName(speed) {
  for (const [name, size] of [["d", 86400], ["h", 3600], ["min", 60]])
    if (speed >= size && speed % size === 0) return `${speed / size} ${name} a second`;
  return `${speed} s a second`;
}

export class Player {
  // `placed` and `lines` are the graph's nodes and edges with their places
  constructor(record, placed, lines, compact) {
    this.start = record.start;
    this.end = Math.max(record.end, record.start);
    this.compact = compact;
    this.nodes = new Map(placed.map((node) => [node.id, node]));
    this.edges = new Map();
    for (const line of lines) if (line.flow) this.edges.set(`${line.source}>${line.target}`, line.track);
    this.arrivals = [...new Set(record.entities.map((one) => one.arrival))].sort();
    this.legs = [];
    this.times = new Map(); // of each node: when entities came to it and left it
    for (const entity of record.entities) this.follow(entity);
    this.legs.sort((a, b) => a.at - b.at);
    this.places = new Map(); // where each entity was drawn last, so it glides
    this.levels = this.readLevels(record);
    // About three moves a second can be followed with the eye
    const wanted = (3 * (this.end - this.start)) / Math.max(this.legs.length, 1);
    this.speeds = SPEEDS;
    this.speed = SPEEDS[Math.max(0, upTo(SPEEDS, wanted) - 1)];
  }

  // One leg for each stay of an entity at a task, with the way that led there
  follow(entity) {
    const colour = this.arrivals.indexOf(entity.arrival) % COLOURS.length;
    const from = `arrival:${entity.arrival}`;
    this.pass(from, entity.start, entity.start);
    let way = [from];
    const stays = [];
    for (const step of entity.steps) {
      const node = `task:${step.task}`;
      if (!this.nodes.has(node)) continue;
      this.pass(node, step.start, step.end);
      // A task that waits for this one goes on meanwhile, and keeps its entity
      const parent = stays.findLast((one) => one.at <= step.start && one.end > step.start);
      const route = parent ? [parent.node, node] : [...way, node];
      if (!parent) way = step.end > step.start ? [node] : route;
      if (step.end === step.start) continue;
      const leg = { key: entity.key, colour, node, at: step.start, end: step.end, phases: step.phases, track: this.track(route) };
      stays.push(leg);
      this.legs.push(leg);
    }
    if (entity.end === null) return;
    const done = entity.status === "finished";
    if (done) this.pass("exit", entity.end, entity.end);
    const route = done && this.nodes.has("exit") ? [...way, "exit"] : way;
    this.legs.push({ key: entity.key, colour, node: null, at: entity.end, end: entity.end, phases: [], track: this.track(route), lost: !done });
  }

  pass(node, start, end) {
    let times = this.times.get(node);
    if (!times) this.times.set(node, (times = { came: [], left: [] }));
    times.came.push(start);
    times.left.push(end);
  }

  // The points along a way through several nodes, with the length up to each
  track(route) {
    const points = [];
    for (let i = 1; i < route.length; i++) {
      const known = this.edges.get(`${route[i - 1]}>${route[i]}`);
      points.push(...(known || [this.side(route[i - 1], 1), this.side(route[i], 0)]));
    }
    if (!points.length) points.push(this.side(route[0], 1));
    const lengths = [0];
    for (let i = 1; i < points.length; i++)
      lengths.push(lengths[i - 1] + Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]));
    return { points, lengths };
  }

  side(id, right) {
    const node = this.nodes.get(id);
    return node ? [node.x + right * node.width, node.y + node.height / 2] : [0, 0];
  }

  along({ points, lengths }, part) {
    const wanted = part * lengths[lengths.length - 1];
    const i = Math.min(Math.max(upTo(lengths, wanted), 1), points.length - 1);
    if (points.length === 1) return points[0];
    const [a, b] = [points[i - 1], points[i]], long = lengths[i] - lengths[i - 1];
    const share = long ? (wanted - lengths[i - 1]) / long : 1;
    return [a[0] + (b[0] - a[0]) * share, a[1] + (b[1] - a[1]) * share];
  }

  // The members of a family, such as desk[0] and desk[1], are one node
  readLevels(record) {
    const found = new Map();
    for (const [category, kind] of Object.entries(KINDS))
      for (const [name, rows] of Object.entries(record[category])) {
        const id = `${kind}:${name.replace(/\[.*$/, "")}`;
        if (!found.has(id)) found.set(id, []);
        found.get(id).push({ rows, times: rows.map((row) => row[0]) });
      }
    for (const times of this.times.values()) {
      times.came.sort((a, b) => a - b);
      times.left.sort((a, b) => a - b);
    }
    return found;
  }

  // What each node shows at a time, in the form graph.py gives for a run
  values(at) {
    const waiting = new Map();
    for (const leg of this.legs) {
      if (leg.at > at) break;
      if (leg.node && leg.end > at && this.phase(leg, at)?.[0] === "wait")
        waiting.set(leg.node, (waiting.get(leg.node) || 0) + 1);
    }
    const values = {};
    for (const [id, node] of this.nodes) {
      const times = this.times.get(id);
      if (["resource", "store", "container"].includes(node.kind)) values[id] = this.level(id, at);
      else if (node.kind === "arrival") values[id] = { line: `${count(times ? upTo(times.came, at) : 0)} started` };
      else if (node.kind === "exit") values[id] = { line: `${count(times ? upTo(times.came, at) : 0)} finished` };
      else {
        const queue = waiting.get(id);
        values[id] = { line: `${count(times ? upTo(times.left, at) : 0)} done${queue ? `, ${count(queue)} waiting` : ""}` };
      }
    }
    return values;
  }

  level(id, at) {
    const sum = [0, 0, 0];
    let limited = true, known = false;
    for (const { rows, times } of this.levels.get(id) || []) {
      const row = rows[upTo(times, at) - 1];
      if (!row) continue;
      known = true;
      sum[0] += row[1];
      sum[1] += row[2] ?? 0;
      sum[2] += row[3] ?? 0;
      limited = limited && row[2] !== null;
    }
    if (!known) return {};
    const of = limited ? ` of ${count(sum[1])}` : "";
    if (!id.startsWith("resource:")) return { line: `${count(sum[0])}${of}` };
    return { units: sum[1], busy: sum[0], queue: sum[2], line: `${count(sum[0])}${of} busy, ${count(sum[2])} waiting` };
  }

  phase(leg, at) {
    return leg.phases.find((phase) => phase[1] <= at && at < phase[2]);
  }

  // Each entity that is to be seen at a time, with its place in the graph
  scene(at, seconds, grow) {
    const step = STEP * grow, wide = 18 * grow;
    const far = TRAVEL * this.speed, dots = [], more = [];
    const lines = new Map(), served = new Map();
    for (const leg of this.legs) {
      if (leg.at > at) break;
      const long = leg.node ? Math.min(far, 0.6 * (leg.end - leg.at)) : far;
      if (leg.node ? leg.end <= at : leg.at + long <= at) continue;
      if (at < leg.at + long) {
        const part = (at - leg.at) / long, eased = part * part * (3 - 2 * part);
        dots.push({ leg, place: this.along(leg.track, leg.lost ? 0 : eased), fade: leg.lost ? 1 - part : 1, moving: true });
        continue;
      }
      const phase = this.phase(leg, at), groups = phase?.[0] === "wait" ? lines : served;
      if (!groups.has(leg.node)) groups.set(leg.node, []);
      groups.get(leg.node).push({ leg, phase });
    }
    const columns = this.compact ? 3 : 5, rows = 3;
    for (const [id, line] of lines) {
      const node = this.nodes.get(id), middle = node.y + node.height / 2, most = columns * rows;
      line.sort((a, b) => a.phase[1] - b.phase[1]);
      line.slice(0, most).forEach((one, i) => {
        const row = Math.floor(i / columns);
        dots.push({ ...one, place: [node.x - 4 - 7 * grow - (i % columns) * step, middle + [0, -1, 1][row] * step] });
      });
      if (line.length > most) more.push({ text: `+${count(line.length - most)}`, x: node.x - 4 - (columns * step) / 2, y: middle + 2.5 * step });
    }
    for (const [id, busy] of served) {
      const node = this.nodes.get(id), most = Math.floor((node.width - 20 - 1.2 * wide) / wide), y = node.y + node.height + 3 + 8 * grow;
      busy.slice(0, most).forEach((one, i) => dots.push({ ...one, place: [node.x + 6 + 8 * grow + i * wide, y] }));
      if (busy.length > most) more.push({ text: `+${count(busy.length - most)}`, x: node.x + 10 + 8 * grow + most * wide, y });
    }
    this.glide(dots, seconds);
    return { dots, more };
  }

  // Moves what waits or is served towards its place, as when the one before it leaves
  glide(dots, seconds) {
    const places = new Map();
    for (const dot of dots) {
      const before = this.places.get(dot.leg);
      if (!dot.moving && before && seconds !== null) {
        const share = 1 - Math.exp(-seconds * 14);
        dot.place = before.map((value, i) => value + (dot.place[i] - value) * share);
      }
      places.set(dot.leg, dot.place);
    }
    this.places = places;
  }

  // `seconds` since the last picture, or null when the time was moved by hand
  draw(canvas, view, at, seconds) {
    const { clientWidth: width, clientHeight: height } = canvas, sharp = devicePixelRatio || 1;
    if (canvas.width !== Math.round(width * sharp) || canvas.height !== Math.round(height * sharp)) {
      canvas.width = Math.round(width * sharp);
      canvas.height = Math.round(height * sharp);
    }
    const style = getComputedStyle(canvas), colour = (name) => style.getPropertyValue(name).trim();
    const colours = COLOURS.map(colour), edge = colour("--graph"), quiet = colour("--track"), bad = colour("--bad");
    const pen = canvas.getContext("2d");
    pen.setTransform(1, 0, 0, 1, 0, 0);
    pen.clearRect(0, 0, canvas.width, canvas.height);
    pen.setTransform(sharp * view.k, 0, 0, sharp * view.k, sharp * view.x, sharp * view.y);
    const grow = Math.min(Math.max(READABLE / view.k, 1), 1.7);
    const { dots, more } = this.scene(at, seconds, grow);
    const circle = (x, y, radius, from = 0, part = 1) => {
      pen.beginPath();
      pen.arc(x, y, radius * grow, from, from + 2 * Math.PI * part);
    };
    // What moves passes behind the nodes, so their words can be read
    const outside = new Path2D();
    outside.rect(-1e5, -1e5, 2e5, 2e5);
    for (const node of this.nodes.values()) outside.rect(node.x, node.y, node.width, node.height);
    for (const { leg, place: [x, y], phase, fade = 1, moving } of dots) {
      pen.globalAlpha = fade;
      if (moving) {
        pen.save();
        pen.clip(outside, "evenodd");
      }
      pen.fillStyle = leg.lost ? bad : colours[leg.colour];
      if (phase?.[0] === "service") {
        // The ring fills as the service goes on
        pen.lineWidth = 2 * grow;
        pen.strokeStyle = quiet;
        circle(x, y, 7);
        pen.stroke();
        pen.strokeStyle = colours[leg.colour];
        circle(x, y, 7, -Math.PI / 2, (at - phase[1]) / (phase[2] - phase[1]));
        pen.stroke();
        circle(x, y, 3.6);
        pen.fill();
        continue;
      }
      circle(x, y, moving ? 5.5 : 4.5);
      pen.fill();
      pen.lineWidth = 1.5 * grow;
      pen.strokeStyle = edge;
      pen.stroke();
      if (moving) pen.restore();
    }
    pen.globalAlpha = 1;
    pen.font = `600 ${11 * grow}px ${style.fontFamily}`;
    pen.textAlign = "center";
    pen.textBaseline = "middle";
    pen.fillStyle = colour("--text");
    for (const { text, x, y } of more) pen.fillText(text, x, y);
    this.drawn = dots;
  }

  // What to say of the entity at a point of the graph, or null
  told(x, y, at) {
    let best = null, least = 10;
    for (const dot of this.drawn || []) {
      const away = Math.hypot(dot.place[0] - x, dot.place[1] - y);
      if (away < least) [best, least] = [dot, away];
    }
    if (!best) return null;
    const { leg, phase } = best, task = leg.node?.slice(5);
    if (!leg.node) return `${leg.key}: ${leg.lost ? "left before the end" : "finished"}`;
    if (!phase) return `${leg.key}: at ${task}`;
    return `${leg.key}: ${phase[0] === "wait" ? "waiting for" : "in"} ${task} for ${clock(at - phase[1], this.end - this.start)}`;
  }
}
