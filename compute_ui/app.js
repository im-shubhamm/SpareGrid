const byId = id => document.getElementById(id);
let token = '';
let retrying = false;
let cancelling = false;
const localPool = ['localhost', '127.0.0.1', '[::1]'].includes(location.hostname);
byId('pool-scope').textContent = localPool
  ? 'Local pool · use the token from .env.sparegrid'
  : 'Hosted pool · use the token for this deployment';
let snapshot = null;
let selectedWorker = null;
let selectedBatch = null;
let batch = null;

async function api(path, options = {}) {
  const headers = {Authorization: 'Bearer ' + token};
  if (options.body !== undefined) headers['Content-Type'] = 'application/json';
  const response = await fetch(path, {...options, headers});
  if (!response.ok) {
    const data = await response.json().catch(() => ({}));
    throw new Error(data.error || 'Request failed (' + response.status + ')');
  }
  return response;
}
function message(value) {
  byId('notice').textContent = value;
}
function setWorker(id) {
  selectedWorker = id;
  for (const button of byId('workers').querySelectorAll('button')) {
    button.setAttribute('aria-pressed', String(button.dataset.worker === id));
  }
  updateSelectedWorker();
}
function updateSelectedWorker() {
  const worker = snapshot.workers.find(worker => worker.id === selectedWorker);
  byId('revoke').hidden = !worker || worker.state === 'revoked';
  if (worker) byId('connection').textContent = 'Inspecting ' + worker.name;
}
const kindNames = {
  checksum: 'Checksums', compress: 'Compression', thumbnail: 'Images',
  'c-build': 'C files', 'c-project': 'C projects'
};
function waitingReason(task) {
  if (task.state !== 'queued') return '';
  const capable = snapshot.workers.filter(worker => worker.state !== 'revoked' && worker.kinds?.includes(task.kind));
  if (!capable.length) return 'No paired worker has advertised ' + (kindNames[task.kind] || task.kind);
  const online = capable.filter(worker => worker.state !== 'offline');
  if (!online.length) return 'Compatible workers are offline';
  if (online.some(worker => worker.state === 'ready')) return 'Waiting for a compatible worker to claim this task';
  if (online.every(worker => worker.state === 'busy')) return 'All online compatible workers are busy';
  if (online.every(worker => worker.state !== 'busy')) return 'Compatible workers are paused or waiting for lower load';
  return 'Compatible workers are busy, paused, or waiting for lower load';
}
function renderPool(data) {
  snapshot = data;
  updateSelectedWorker();
  const {counts, workers, batches} = data;
  byId('totals').textContent = [
    counts.queued + ' queued', counts.running + ' running',
    counts.complete + ' done', counts.failed + ' failed', (counts.cancelled || 0) + ' cancelled'
  ].join(' · ');
  if (!workers.length) byId('workers').textContent = 'No paired workers yet.';
  else byId('workers').replaceChildren(...workers.map(worker => {
    const row = document.createElement('div');
    row.className = 'worker';
    const name = document.createElement('button');
    name.type = 'button';
    name.textContent = worker.name;
    name.dataset.worker = worker.id;
    name.setAttribute('aria-pressed', String(selectedWorker === worker.id));
    name.onclick = () => setWorker(worker.id);
    const info = document.createElement('span');
    info.className = 'entry-status';
    info.textContent = worker.state === 'busy'
      ? worker.kind + ' · ' + worker.job.slice(0, 8)
      : ({load_limit:'Waiting for lower system load', paused:'Paused by owner'}[worker.state]
         || worker.state);
    const capabilities = document.createElement('small');
    capabilities.className = 'worker-capabilities';
    capabilities.textContent = (worker.kinds || []).map(kind => kindNames[kind] || kind).join(' · ');
    const description = document.createElement('div');
    description.append(name, capabilities);
    row.append(description, info);
    return row;
  }));
  if (!selectedBatch) selectedBatch = batches[0] || null;
  const choices = selectedBatch && !batches.includes(selectedBatch) ? [selectedBatch, ...batches] : batches;
  byId('batches').replaceChildren(...(choices.length
    ? choices.map(id => new Option(id.slice(0, 8), id, false, id === selectedBatch))
    : [new Option('No batches yet', '')]));
}
let animatedBatch = null;
let lastEvent = 0;
let motions = [];
let motion = null;
let replaying = false;
const animatedKinds = ['claimed', 'reassigned', 'complete', 'failed'];

function eventText(event) {
  const action = event.kind === 'reassigned'
    ? 'reassigned from ' + event.previous_worker + ' to ' + event.worker
    : event.kind + ' by ' + event.worker;
  return event.label + ' · ' + action;
}
function observeBatch(data) {
  const events = [...(data?.events || [])].reverse();
  byId('replay').disabled = replaying || !events.some(event => animatedKinds.includes(event.kind));
  if (animatedBatch !== data?.id) {
    animatedBatch = data?.id;
    lastEvent = events.at(-1)?.sequence || 0;
    motions = [];
    motion = null;
    replaying = false;
    byId('replay').disabled = !events.some(event => animatedKinds.includes(event.kind));
    byId('map-event').textContent = '';
    return;
  }
  const fresh = events.filter(event => event.sequence > lastEvent);
  if (!replaying) {
    motions.push(...fresh.filter(event => animatedKinds.includes(event.kind)));
    motions = motions.slice(-24);
  }
  if (fresh.length) lastEvent = fresh.at(-1).sequence;
}
byId('replay').onclick = () => {
  motions = [...(batch?.events || [])].reverse()
    .filter(event => animatedKinds.includes(event.kind)).slice(-24);
  if (!motions.length) return;
  motion = null;
  replaying = true;
  byId('replay').disabled = true;
  byId('pool-map').scrollIntoView({block: 'nearest'});
};

function renderBatch(data) {
  batch = data;
  observeBatch(data);
  byId('activity').hidden = !data?.events?.length;
  byId('events').replaceChildren(...(data?.events || []).map(event => {
    const item = document.createElement('li');
    const time = new Date(event.created * 1000).toLocaleTimeString();
    item.textContent = time + ' · ' + eventText(event);
    return item;
  }));
  const terminal = data && !data.counts.queued && !data.counts.running;
  byId('export').disabled = !terminal;
  byId('cancel').hidden = !data || Boolean(terminal);
  byId('cancel').disabled = cancelling;
  byId('retry').hidden = !terminal || !data.counts.failed;
  byId('retry').disabled = retrying;
  byId('retry').textContent = data?.retry_batch ? 'Open retry batch' : 'Retry failed files';
  byId('batch-note').textContent = [
    data?.retry_of ? 'Retry of batch ' + data.retry_of.slice(0, 8) : '',
    data?.counts.cancelled ? data.counts.cancelled + ' cancelled. Completed outputs are still available.' : ''
  ].filter(Boolean).join(' · ');
  byId('tasks').replaceChildren(...(data?.tasks || []).map(task => {
    const row = document.createElement('div');
    row.className = 'task';
    const label = document.createElement('strong');
    label.textContent = task.label;
    const detail = document.createElement('span');
    detail.className = 'entry-status';
    const worker = snapshot.workers.find(entry => entry.id === task.worker);
    detail.textContent = [task.state, worker?.name, task.attempts ? 'attempt ' + task.attempts : '',
      task.state === 'failed' ? task.result : waitingReason(task)].filter(Boolean).join(' · ');
    row.append(label, detail);
    return row;
  }));
}
async function refreshBatch() {
  const id = selectedBatch;
  const report = id ? await (await api('/batches/' + id)).json() : null;
  if (id === selectedBatch) renderBatch(report);
}
async function refresh() {
  renderPool(await (await api('/pool')).json());
  await refreshBatch();
}
byId('unlock').onsubmit = async event => {
  event.preventDefault();
  token = byId('token').value.trim();
  try {
    await refresh();
    byId('workspace').hidden = false;
    byId('unlock').hidden = true;
    byId('token').value = '';
    byId('connection').textContent = 'Connected';
    message('');
    requestAnimationFrame(paint);
    poll();
  } catch (error) {
    token = '';
    message(error.message);
  }
};
async function poll() {
  try {
    await refresh();
    if (byId('connection').textContent === 'Reconnecting…') byId('connection').textContent = 'Connected';
  } catch {
    byId('connection').textContent = 'Reconnecting…';
  }
  setTimeout(poll, 2000);
}
byId('batches').onchange = async event => {
  selectedBatch = event.target.value;
  renderBatch(null);
  try { await refreshBatch(); } catch (error) { message(error.message); }
};
byId('revoke').onclick = async () => {
  const worker = snapshot?.workers.find(entry => entry.id === selectedWorker);
  if (!worker || !confirm('Unpair ' + worker.name + '? Any unfinished task will return to the queue.')) return;
  const button = byId('revoke');
  button.disabled = true;
  try {
    await api('/workers/' + worker.id + '/revoke', {method: 'POST', body: '{}'});
    byId('worker-note').textContent = worker.name + ' was unpaired.';
    await refresh();
  } catch (error) {
    byId('worker-note').textContent = error.message;
  } finally {
    button.disabled = false;
  }
};
byId('invite').onclick = async () => {
  try {
    const invite = await (await api('/pair/create', {method: 'POST', body: '{}'})).json();
    byId('invite-info').textContent = 'One-time code (10 minutes): ' + invite.code;
  } catch (error) { message(error.message); }
};
byId('worker-download').onclick = async () => {
  try {
    const response = await api('/worker-download');
    const url = URL.createObjectURL(await response.blob());
    const link = document.createElement('a');
    link.href = url;
    link.download = 'sparegrid-mac-worker.zip';
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 5000);
  } catch (error) { message(error.message); }
};
function base64(buffer) {
  const bytes = new Uint8Array(buffer);
  let binary = '';
  for (let offset = 0; offset < bytes.length; offset += 8192) {
    binary += String.fromCharCode(...bytes.subarray(offset, offset + 8192));
  }
  return btoa(binary);
}
byId('submit').onsubmit = async event => {
  event.preventDefault();
  const form = event.currentTarget;
  const button = event.submitter || form.querySelector('button');
  const feedback = byId('submit-status');
  const files = [...byId('files').files];
  if (!files.length) {
    feedback.textContent = 'Choose at least one file.';
    return;
  }
  if (files.length > 64 || files.reduce((size, file) => size + file.size, 0) > 11 * 1024 * 1024) {
    feedback.textContent = 'Choose up to 64 files totaling 11 MiB or less.';
    return;
  }
  button.disabled = true;
  button.textContent = 'Queuing…';
  feedback.textContent = 'Preparing ' + files.length + ' file(s)…';
  try {
    const kind = byId('kind').value;
    const tasks = await Promise.all(files.map(async file => ({
      label: file.name, kind, input: base64(await file.arrayBuffer())
    })));
    feedback.textContent = 'Uploading files…';
    const result = await (await api('/batches', {method: 'POST', body: JSON.stringify({tasks})})).json();
    selectedBatch = result.id;
    form.reset();
    feedback.textContent = 'Batch ' + result.id.slice(0, 8) + ' queued. See Batch results below.';
    try { await refresh(); }
    catch { feedback.textContent += ' Results will update when the coordinator responds.'; }
  } catch (error) {
    feedback.textContent = 'Could not queue batch: ' + error.message;
  } finally {
    button.disabled = false;
    button.textContent = 'Queue batch';
  }
};
byId('cancel').onclick = async () => {
  if (!batch || cancelling || !confirm('Cancel every unfinished task in this batch?')) return;
  const id = batch.id;
  cancelling = true;
  byId('cancel').disabled = true;
  try {
    await api('/batches/' + id + '/cancel', {method: 'POST', body: '{}'});
    await refresh();
  } catch (error) {
    message(error.message);
  } finally {
    cancelling = false;
    byId('cancel').disabled = false;
  }
};
byId('retry').onclick = async () => {
  if (!batch || retrying) return;
  const source = batch;
  retrying = true;
  byId('retry').disabled = true;
  try {
    const id = source.retry_batch || (await (await api('/batches/' + source.id + '/retry',
      {method: 'POST', body: '{}'})).json()).id;
    selectedBatch = id;
    await refresh();
  } catch (error) {
    byId('batch-note').textContent = error.message;
  } finally {
    retrying = false;
    byId('retry').disabled = false;
  }
};
byId('export').onclick = async () => {
  if (!batch) return;
  const id = batch.id;
  try {
    const response = await api('/batches/' + id + '/archive');
    const url = URL.createObjectURL(await response.blob());
    const link = document.createElement('a');
    link.href = url;
    link.download = 'sparegrid-' + id.slice(0, 8) + '.zip';
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 5000);
  } catch (error) { message(error.message); }
};

const canvas = byId('pool-map');
const ctx = canvas.getContext('2d');
let angle = -0.25;
let drag = null;
let hitTargets = [];
const reduceMotion = matchMedia('(prefers-reduced-motion: reduce)');
function paint(now) {
  const width = canvas.clientWidth, height = canvas.clientHeight;
  const ratio = devicePixelRatio || 1;
  if (canvas.width !== Math.round(width * ratio) || canvas.height !== Math.round(height * ratio)) {
    canvas.width = Math.round(width * ratio);
    canvas.height = Math.round(height * ratio);
  }
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
  ctx.clearRect(0, 0, width, height);
  const scale = Math.min(width / 12, height / 8);
  const project = (x, y, z) => {
    const across = x * Math.cos(angle) - z * Math.sin(angle);
    const depth = x * Math.sin(angle) + z * Math.cos(angle);
    const perspective = 11 / (11 + depth * .65);
    return [width / 2 + across * scale * perspective,
      height * .52 + (depth * .52 - y) * scale * perspective, depth, perspective];
  };
  function line(from, to, color) {
    ctx.strokeStyle = color;
    ctx.beginPath();ctx.moveTo(from[0], from[1]);ctx.lineTo(to[0], to[1]);ctx.stroke();
  }
  for (let i = -5; i <= 5; i++) {
    line(project(i, -.65, -5), project(i, -.65, 5), '#344361');
    line(project(-5, -.65, i), project(5, -.65, i), '#344361');
  }
  if (motion && now - motion.started >= 850) motion = null;
  if (!motion && motions.length) {
    motion = {event: motions.shift(), started: now};
    byId('map-event').textContent = (replaying ? 'Replay · ' : '') + eventText(motion.event);
  } else if (!motion && replaying) {
    replaying = false;
    byId('replay').disabled = false;
    byId('map-event').textContent = 'Replay complete. Showing the live pool.';
  }
  const focusIds = [motion?.event.worker_id, motion?.event.previous_worker_id];
  const workers = (snapshot?.workers || []).filter(worker =>
    worker.state !== 'revoked' || focusIds.includes(worker.id));
  const positioned = workers.map((worker, index) => {
    const position = 2 * Math.PI * index / workers.length;
    return {worker, coords: project(4.25 * Math.cos(position), 0, 4.25 * Math.sin(position))};
  }).sort((a, b) => b.coords[2] - a.coords[2]);
  const center = project(0, 0, 0);
  for (const {worker, coords} of positioned) {
    line(center, coords, worker.state === 'busy' ? '#9ef3d0' : '#596681');
    if (worker.state === 'busy') {
      const phase = reduceMotion.matches ? .65 : (now % 1700) / 1700;
      ctx.fillStyle = '#9ef3d0';
      ctx.beginPath();
      ctx.arc(center[0] + (coords[0] - center[0]) * phase,
        center[1] + (coords[1] - center[1]) * phase, 4, 0, Math.PI * 2);
      ctx.fill();
    }
  }
  if (motion) {
    const {event, started} = motion;
    const lookup = id => positioned.find(entry => entry.worker.id === id)?.coords;
    const target = lookup(event.worker_id);
    const previous = lookup(event.previous_worker_id);
    let route;
    if (target) {
      const returning = event.kind === 'complete' || event.kind === 'failed';
      route = returning ? [target, center] : [center, target];
      if (event.kind === 'reassigned' && previous) route = [previous, center, target];
    }
    if (route) {
      const color = event.kind === 'failed' ? '#ff9d9d' : event.kind === 'reassigned' ? '#ffd789' : '#b2a7ff';
      for (let i = 1; i < route.length; i++) line(route[i - 1], route[i], color);
      if (!reduceMotion.matches) {
        const progress = Math.min(.999, (now - started) / 850) * (route.length - 1);
        const segment = Math.floor(progress), fraction = progress - segment;
        const [from, to] = [route[segment], route[segment + 1]];
        ctx.fillStyle = color;
        ctx.beginPath();
        ctx.arc(from[0] + (to[0] - from[0]) * fraction,
          from[1] + (to[1] - from[1]) * fraction, 6, 0, Math.PI * 2);
        ctx.fill();
      }
    }
  }
  function node(coords, label, color) {
    const [x, y,, perspective] = coords, radius = 13 * perspective;
    ctx.fillStyle = color;
    ctx.beginPath();ctx.arc(x, y, radius, 0, Math.PI * 2);ctx.fill();
    ctx.font = '600 12px system-ui';ctx.textAlign = 'center';
    ctx.strokeStyle = '#101420';ctx.lineWidth = 3;
    ctx.strokeText(label, x, y - radius - 7, 120);
    ctx.fillStyle = '#f1f4fe';ctx.fillText(label, x, y - radius - 7, 120);
    ctx.lineWidth = 1;
    return radius;
  }
  node(center, 'Queue · ' + (snapshot?.counts.queued || 0), '#b2a7ff');
  hitTargets = positioned.map(({worker, coords}) => ({
    id: worker.id, coords,
    radius: node(coords, worker.name, worker.id === selectedWorker ? '#ffffff'
      : worker.state === 'busy' ? '#9ef3d0' : worker.state === 'ready' ? '#91b7ff' : '#758096')
  }));
  requestAnimationFrame(paint);
}
canvas.onpointerdown = event => {
  drag = {start: event.clientX, angle};
  canvas.setPointerCapture(event.pointerId);
};
canvas.onpointermove = event => { if (drag) angle = drag.angle + (event.clientX - drag.start) * .008; };
canvas.onpointerup = event => {
  if (drag && Math.abs(event.clientX - drag.start) < 5) {
    const rect = canvas.getBoundingClientRect();
    const hit = [...hitTargets].reverse().find(({coords, radius}) =>
      Math.hypot(coords[0] - event.clientX + rect.left, coords[1] - event.clientY + rect.top) <= radius + 5);
    if (hit) setWorker(hit.id);
  }
  drag = null;
};
canvas.onpointercancel = () => { drag = null; };
canvas.onkeydown = event => {
  if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
    event.preventDefault();
    angle += event.key === 'ArrowLeft' ? -.15 : .15;
  }
};
