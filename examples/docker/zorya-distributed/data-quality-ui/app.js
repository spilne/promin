const byId = (id) => document.getElementById(id);
const dataset = byId("dataset");
const profile = byId("profile");
const status = byId("status");
const report = byId("report");
const question = byId("question");
const send = byId("send");
const messages = byId("messages");
let datasets;

async function request(url, options) {
  const response = await fetch(url, options);
  if (!response.ok) {
    const { message } = await response.json().catch(() => ({}));
    throw new Error(message ?? `Request failed (HTTP ${response.status}).`);
  }
  return response;
}

function post(url, body) {
  return request(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

function resetSelection() {
  const sample = datasets.find(({ id }) => id === dataset.value);
  byId("description").textContent = sample.description;
  status.textContent = `Profile ${sample.label} to see its quality report.`;
  report.hidden = true;
  messages.replaceChildren();
}

function renderReport(result) {
  byId("row-count").textContent = result.rowCount;
  byId("duplicate-count").textContent = result.duplicateRows;
  byId("missing-count").textContent = result.columns.reduce(
    (sum, column) => sum + column.missing,
    0,
  );
  const rows = result.columns.map(({ name, type, missing }) => {
    const row = document.createElement("tr");
    for (const value of [name, type, missing]) {
      row.insertCell().textContent = value;
    }
    return row;
  });
  byId("columns").replaceChildren(...rows);
  report.hidden = false;
  status.textContent = "Profile complete.";
}

async function followProfile(workflowId, { allowMissing = false } = {}) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const response = await fetch(`/api/profiles/${encodeURIComponent(workflowId)}`, {
      signal: AbortSignal.timeout(5_000),
    });
    if (allowMissing && response.status === 404) {
      status.textContent = "No profile was started.";
      return;
    }
    if (!response.ok) throw new Error("The profile run could not be read.");
    const run = await response.json();
    if (run.status === "completed") {
      renderReport(run.result);
      return;
    }
    if (["failed", "cancelled", "tripwire"].includes(run.status)) {
      throw new Error(`The profile run ended with status ${run.status}.`);
    }
    status.textContent =
      run.status === "running" ? "Worker is profiling the dataset…" : "Waiting for a worker…";
    await new Promise((resolve) => setTimeout(resolve, 350));
  }
  throw new Error("The profile is still running. Check the Zorya coordinator for its status.");
}

function addMessage(text, className) {
  const bubble = document.createElement("p");
  bubble.textContent = text;
  bubble.className = className;
  messages.append(bubble);
  messages.scrollTop = messages.scrollHeight;
  return bubble;
}

async function streamReply(response, bubble) {
  let buffer = "";
  let finished = false;
  for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
    buffer += chunk;
    let separator;
    while ((separator = /\r?\n\r?\n/.exec(buffer))) {
      const frame = buffer.slice(0, separator.index);
      buffer = buffer.slice(separator.index + separator[0].length);
      const event = /^event: *(.*)$/m.exec(frame)?.[1];
      const data = /^data: *(.*)$/m.exec(frame)?.[1];
      if (!data) continue;
      const payload = JSON.parse(data);
      if (event === "error") throw new Error("The agent could not complete its reply.");
      if (event === "finish") {
        finished = true;
        bubble.textContent = payload.text;
      } else if (payload.delta) {
        if (bubble.textContent === "Working…") bubble.textContent = "";
        bubble.textContent += payload.delta;
      }
      messages.scrollTop = messages.scrollHeight;
    }
  }
  if (!finished) throw new Error("The agent connection closed before it finished.");
}

async function run(action) {
  for (const control of [dataset, question, profile, send]) control.disabled = true;
  status.textContent = "Starting…";
  report.hidden = true;
  try {
    await action();
  } catch (error) {
    status.textContent = error.message;
  } finally {
    for (const control of [dataset, question, profile, send]) control.disabled = false;
  }
}

dataset.addEventListener("change", resetSelection);
profile.addEventListener("click", () =>
  run(async () => {
    const response = await post("/api/profiles", { datasetId: dataset.value });
    const { workflowId } = await response.json();
    await followProfile(workflowId);
  }),
);

byId("chat").addEventListener("submit", (event) => {
  event.preventDefault();
  const prompt = question.value.trim();
  if (!prompt) return;
  void run(async () => {
    addMessage(prompt, "question");
    question.value = "";
    const reply = addMessage("Working…", "reply");
    let response;
    try {
      response = await post("/api/chat", { datasetId: dataset.value, question: prompt });
      await streamReply(response, reply);
    } catch (error) {
      reply.textContent = error.message;
      throw error;
    }
    await followProfile(response.headers.get("x-profile-run-id"), { allowMissing: true });
  });
});

async function loadDatasets() {
  try {
    const response = await request("/api/datasets");
    ({ datasets } = await response.json());
    dataset.replaceChildren(...datasets.map(({ id, label }) => new Option(label, id)));
    resetSelection();
    for (const control of [dataset, profile, send]) control.disabled = false;
  } catch (error) {
    status.textContent = error.message;
  }
}
void loadDatasets();
