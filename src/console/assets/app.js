(() => {
  const state = {
    user: null,
    activeBucket: null,
    prefix: "",
    policies: [],
    uploadQueue: [],
    isUploading: false,
    nextQueueId: 1,
    clusterInfo: { control_port: 9002, cluster_token: "" },
    clusterNodes: [],
    folderTree: null,
    activeBucketLocked: false,
    activeBucketConfig: null,
    replPollTimer: null,
  };

  function nodePhysicalLimitBytes(n) {
    return Math.min(n.disk_total_bytes || 0, (n.disk_free_bytes || 0) + (n.melodi_used_bytes || 0));
  }

  function nodeEffectiveLimitBytes(n) {
    const phys = nodePhysicalLimitBytes(n);
    return n.quota_bytes ? Math.min(n.quota_bytes, phys) : phys;
  }

  function updateBucketMaxHint(containerId, hintId, inputId) {
    const checked = Array.from($(containerId).querySelectorAll("input:checked")).map((el) => el.value);
    let maxBytes = 0;
    for (const id of checked) {
      const node = state.clusterNodes.find((n) => n.node_id === id);
      if (node) maxBytes += nodeEffectiveLimitBytes(node);
    }
    const maxMb = Math.floor(maxBytes / (1024 * 1024));
    $(hintId).textContent = checked.length
      ? `Capacité max cumulée des serveurs choisis : ${formatBytes(maxBytes)} (${maxMb} Mo)`
      : `Veuillez sélectionner au moins 1 serveur`;
    if (maxMb > 0) $(inputId).max = String(maxMb);
    else $(inputId).removeAttribute("max");
  }

  const $ = (id) => document.getElementById(id);

  function toast(msg, type = "ok") {
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = msg;
    $("toast-container").appendChild(el);
    setTimeout(() => el.remove(), 3500);
  }

  function formatBytes(bytes) {
    if (!bytes) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    const i = Math.floor(Math.log(bytes) / Math.log(1024));
    return `${(bytes / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
  }

  function formatDate(iso) {
    if (!iso) return "-";
    return new Date(iso).toLocaleString();
  }

  async function api(path, opts = {}) {
    const res = await fetch(path, {
      credentials: "same-origin",
      ...opts,
      headers: {
        ...(opts.body && !(opts.body instanceof FormData)
          ? { "Content-Type": "application/json" }
          : {}),
        ...(opts.headers || {}),
      },
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      if (res.status === 401 && path !== "/api/v1/login") {
        showLogin();
      }
      throw new Error(data.error || `HTTP ${res.status}`);
    }
    return data;
  }

  function showLogin() {
    $("app-shell").classList.add("hidden");
    $("login-view").classList.remove("hidden");
  }

  function showApp(me) {
    state.user = me;
    $("login-view").classList.add("hidden");
    $("app-shell").classList.remove("hidden");
    $("current-user-name").textContent = me.access_key;
    $("server-region").textContent = me.region;
    document.querySelectorAll(".admin-only").forEach((el) => {
      el.classList.toggle("hidden", !me.is_root);
    });
    switchView("dashboard");
  }

  function switchView(view) {
    document.querySelectorAll(".nav-item").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.view === view);
    });
    document.querySelectorAll(".view").forEach((sec) => {
      sec.classList.toggle("hidden", sec.id !== `view-${view}`);
    });
    if (view === "dashboard") loadDashboard();
    if (view === "buckets") {
      state.activeBucket = null;
      state.prefix = "";
      $("bucket-browser-panel").classList.add("hidden");
      $("buckets-list-panel").classList.remove("hidden");
      loadBuckets();
    }
    if (view === "users") loadUsers();
    if (view === "policies") loadPolicies();
    if (view === "cluster") loadCluster();
    if (view === "replication") {
      loadReplication();
    } else if (state.replPollTimer) {
      clearInterval(state.replPollTimer);
      state.replPollTimer = null;
    }
  }

  // Dashboard
  async function loadDashboard() {
    try {
      const data = await api("/api/v1/stats");
      $("stat-nodes").textContent = `${data.cluster.online_nodes} / ${data.cluster.total_nodes}`;
      $("stat-disk-free").textContent = formatBytes(data.cluster.disk_free_bytes);
      $("stat-buckets").textContent = data.storage.bucket_count;
      $("stat-objects").textContent = data.storage.total_objects;
      $("stat-size").textContent = formatBytes(data.storage.total_size_bytes);
      $("stat-repl").textContent = `${data.cluster.replication_completed} / ${data.cluster.replication_pending}`;
      $("info-s3").textContent = `http://${data.s3_address}`;
      $("info-control").textContent = `http://${data.control_address}`;
      $("info-region").textContent = data.region;
      $("info-users").textContent = data.iam_users;
      $("info-policies").textContent = data.iam_policies;
    } catch (e) {
      toast(e.message, "error");
    }
  }

  // Buckets
  async function loadBuckets() {
    try {
      const { buckets } = await api("/api/v1/buckets");
      const tbody = $("buckets-tbody");
      tbody.innerHTML = "";
      if (!buckets.length) {
        tbody.innerHTML = `<tr><td colspan="7" class="muted">Aucun bucket pour le moment.</td></tr>`;
        return;
      }
      for (const b of buckets) {
        const tr = document.createElement("tr");
        const vBadge =
          b.versioning === "Enabled"
            ? `<span class="badge ok">Enabled</span>`
            : b.versioning === "Suspended"
            ? `<span class="badge warn">Suspended</span>`
            : `<span class="badge">Unversioned</span>`;
        const quotaHtml = b.quota_bytes
          ? (() => {
              const pct = Math.min(100, Math.round((b.total_size / b.quota_bytes) * 100));
              const cls = pct >= 90 ? "danger" : pct >= 75 ? "warn" : "";
              return `${formatBytes(b.total_size)} / ${formatBytes(b.quota_bytes)}<div class="mini-bar"><div class="mini-bar-fill ${cls}" style="width:${pct}%"></div></div>`;
            })()
          : formatBytes(b.total_size);
        const isReplica = Boolean(b.replicated_from);
        const hasReplicas = (b.replica_buckets || []).length > 0;
        const replHtml = isReplica
          ? `<span class="badge warn">🔒 Réplica de ${b.replicated_from}</span>`
          : hasReplicas
          ? b.replica_buckets.map((r) => `<span class="badge ok">→ ${r.target_bucket}</span>`).join(" ")
          : `<span class="badge">Aucun</span>`;
        const syncBtnHtml = hasReplicas
          ? `<button class="btn btn-secondary btn-sm" data-sync-bucket="${b.name}" title="Synchroniser vers les réplicats">↻ Sync</button>`
          : "";
        const delBtnHtml = isReplica
          ? `<button class="btn btn-ghost btn-sm" disabled title="Bucket verrouillé en mode Réplica (détachez-le depuis ${b.replicated_from})">🔒 Verrouillé</button>`
          : `<button class="btn btn-danger btn-sm" data-del-bucket="${b.name}">Supprimer</button>`;
        tr.innerHTML = `
          <td><button class="link-btn" data-open="${b.name}">${b.name}</button>${isReplica ? ` <span class="badge warn">🔒</span>` : ""}</td>
          <td>${b.object_count}</td>
          <td>${quotaHtml}</td>
          <td>${vBadge}</td>
          <td>${replHtml}</td>
          <td>${formatDate(b.created_at)}</td>
          <td class="right">
            ${syncBtnHtml}
            <button class="btn btn-secondary btn-sm" data-open="${b.name}">Ouvrir</button>
            ${delBtnHtml}
          </td>
        `;
        tbody.appendChild(tr);
      }
    } catch (e) {
      toast(e.message, "error");
    }
  }

  async function openBucket(name, prefix = "") {
    const bucketChanged = state.activeBucket !== name;
    state.activeBucket = name;
    state.prefix = prefix;
    $("buckets-list-panel").classList.add("hidden");
    $("bucket-browser-panel").classList.remove("hidden");
    $("active-bucket-name").textContent = name;
    $("dropzone-path").textContent = `/${name}/${prefix}`;
    try {
      const cfg = await api(`/api/v1/buckets/${encodeURIComponent(name)}/config`);
      state.activeBucketConfig = cfg;
      state.activeBucketLocked = Boolean(cfg.replicated_from);
      $("active-bucket-versioning").textContent = cfg.versioning;
      $("active-bucket-replica-badge").classList.toggle("hidden", !state.activeBucketLocked);
      $("replica-lock-banner").classList.toggle("hidden", !state.activeBucketLocked);
      if (state.activeBucketLocked) {
        $("replica-lock-source").textContent = cfg.replicated_from;
      }
      $("upload-btn-label").classList.toggle("hidden", state.activeBucketLocked);
      $("dropzone").classList.toggle("hidden", state.activeBucketLocked);
      $("new-folder-btn").classList.toggle("hidden", state.activeBucketLocked);
      $("sync-active-bucket-btn").classList.toggle(
        "hidden",
        !(cfg.replica_buckets && cfg.replica_buckets.length > 0)
      );
      renderBreadcrumbs();
      await Promise.all([
        loadObjects(),
        bucketChanged || !state.folderTree ? loadFolderTree() : Promise.resolve(renderFolderTree()),
      ]);
    } catch (e) {
      toast(e.message, "error");
    }
  }

  async function loadFolderTree() {
    if (!state.activeBucket) return;
    try {
      const res = await api(
        `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/objects?prefix=&delimiter=`
      );
      const root = { name: state.activeBucket, prefix: "", count: 0, children: new Map() };
      for (const obj of res.contents || []) {
        root.count++;
        const parts = obj.key.split("/").filter(Boolean);
        // All segments except the last one are folders
        let node = root;
        let acc = "";
        for (let i = 0; i < parts.length - 1; i++) {
          const seg = parts[i];
          acc += seg + "/";
          if (!node.children.has(seg)) {
            node.children.set(seg, { name: seg, prefix: acc, count: 0, children: new Map() });
          }
          node = node.children.get(seg);
          node.count++;
        }
      }
      // Ensure current active virtual prefix (e.g. newly created empty folder) is visible in the tree
      if (state.prefix) {
        const parts = state.prefix.split("/").filter(Boolean);
        let node = root;
        let acc = "";
        for (const seg of parts) {
          acc += seg + "/";
          if (!node.children.has(seg)) {
            node.children.set(seg, { name: seg, prefix: acc, count: 0, children: new Map() });
          }
          node = node.children.get(seg);
        }
      }
      state.folderTree = root;
      renderFolderTree();
    } catch (e) {
      console.error("Folder tree error:", e);
    }
  }

  function renderFolderTree() {
    const container = $("folder-tree");
    if (!container || !state.folderTree) return;
    container.innerHTML = "";

    function appendNode(node, depth) {
      const btn = document.createElement("button");
      btn.className = `tree-row ${state.prefix === node.prefix ? "active" : ""}`;
      btn.style.paddingLeft = `${0.55 + depth * 0.9}rem`;
      btn.dataset.treePrefix = node.prefix;
      const icon = depth === 0 ? "🪣" : state.prefix.startsWith(node.prefix) ? "📂" : "📁";
      btn.innerHTML = `
        <span>${icon}</span>
        <span class="tree-label">${node.name}</span>
        <span class="tree-count">${node.count}</span>
      `;
      container.appendChild(btn);

      const sortedChildren = Array.from(node.children.values()).sort((a, b) =>
        a.name.localeCompare(b.name)
      );
      for (const child of sortedChildren) {
        appendNode(child, depth + 1);
      }
    }

    appendNode(state.folderTree, 0);
  }

  function renderBreadcrumbs() {
    const bc = $("breadcrumbs");
    bc.innerHTML = "";
    const rootBtn = document.createElement("button");
    rootBtn.className = "link-btn";
    rootBtn.textContent = state.activeBucket;
    rootBtn.onclick = () => openBucket(state.activeBucket, "");
    bc.appendChild(rootBtn);

    const parts = state.prefix.split("/").filter(Boolean);
    let acc = "";
    parts.forEach((p) => {
      acc += p + "/";
      const current = acc;
      const sep = document.createElement("span");
      sep.className = "muted";
      sep.textContent = "/";
      bc.appendChild(sep);
      const btn = document.createElement("button");
      btn.className = "link-btn";
      btn.textContent = p;
      btn.onclick = () => openBucket(state.activeBucket, current);
      bc.appendChild(btn);
    });
  }

  async function loadObjects() {
    const url = `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/objects?prefix=${encodeURIComponent(state.prefix)}&delimiter=/`;
    const res = await api(url);
    const tbody = $("objects-tbody");
    tbody.innerHTML = "";

    if (!res.common_prefixes.length && !res.contents.length) {
      tbody.innerHTML = `<tr><td colspan="5" class="muted">Dossier vide. Glissez des fichiers ci-dessus pour uploader.</td></tr>`;
      return;
    }

    for (const cp of res.common_prefixes) {
      const label = cp.slice(state.prefix.length);
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td><button class="link-btn" data-prefix="${cp}">📁 ${label}</button></td>
        <td>-</td>
        <td>Dossier</td>
        <td>-</td>
        <td class="right"></td>
      `;
      tbody.appendChild(tr);
    }

    for (const obj of res.contents) {
      const label = obj.key.slice(state.prefix.length) || obj.key;
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td><button class="link-btn" data-preview="${obj.key}" data-ctype="${obj.content_type}" data-size="${obj.size}">📄 ${label}</button></td>
        <td>${formatBytes(obj.size)}</td>
        <td><code>${obj.content_type}</code></td>
        <td>${formatDate(obj.last_modified)}</td>
        <td class="right">
          <button class="btn btn-primary btn-sm" data-preview="${obj.key}" data-ctype="${obj.content_type}" data-size="${obj.size}">Aperçu</button>
          <button class="btn btn-secondary btn-sm" data-download="${obj.key}">Télécharger</button>
          <button class="btn btn-ghost btn-sm" data-presign="${obj.key}">Lien</button>
          <button class="btn btn-ghost btn-sm" data-versions="${obj.key}">Versions</button>
          ${state.activeBucketLocked ? "" : `<button class="btn btn-danger btn-sm" data-del-obj="${obj.key}">Supprimer</button>`}
        </td>
      `;
      tbody.appendChild(tr);
    }
  }

  function enqueueFiles(files) {
    if (!files || !files.length || !state.activeBucket) return;
    if (state.activeBucketLocked) {
      toast("Ce bucket est verrouillé en mode Réplica — écriture directe interdite", "error");
      return;
    }
    for (const file of files) {
      state.uploadQueue.push({
        id: state.nextQueueId++,
        file,
        bucket: state.activeBucket,
        prefix: state.prefix,
        status: "pending",
        loaded: 0,
        total: file.size,
        speed: 0,
        xhr: null,
        error: null,
      });
    }
    renderUploadQueue();
  }

  function renderUploadQueue() {
    const panel = $("upload-queue-panel");
    const list = $("upload-queue-list");
    const q = state.uploadQueue;

    if (!q.length) {
      panel.classList.add("hidden");
      list.innerHTML = "";
      return;
    }

    panel.classList.remove("hidden");
    const pendingCount = q.filter((i) => i.status === "pending").length;
    const doneCount = q.filter((i) => i.status === "done").length;
    $("queue-count").textContent = q.length;
    $("queue-summary").textContent = state.isUploading
      ? `Envoi en cours... (${doneCount}/${q.length} terminé)`
      : pendingCount > 0
      ? `${pendingCount} fichier(s) en attente — cliquez sur "Démarrer l'upload"`
      : `${doneCount}/${q.length} fichier(s) envoyé(s)`;

    const startBtn = $("start-upload-btn");
    startBtn.disabled = state.isUploading || pendingCount === 0;
    startBtn.textContent = state.isUploading ? "Envoi en cours..." : "Démarrer l'upload";

    list.innerHTML = "";
    for (const item of q) {
      const pct = item.total > 0 ? Math.min(100, Math.round((item.loaded / item.total) * 100)) : item.status === "done" ? 100 : 0;
      const statusBadge =
        item.status === "done"
          ? `<span class="badge ok">Terminé</span>`
          : item.status === "uploading"
          ? `<span class="badge warn">${pct}%</span>`
          : item.status === "error"
          ? `<span class="badge danger">Erreur</span>`
          : item.status === "canceled"
          ? `<span class="badge">Annulé</span>`
          : `<span class="badge">En attente</span>`;

      const speedText =
        item.status === "uploading" && item.speed > 0
          ? ` • ${formatBytes(item.speed)}/s`
          : "";
      const progressText =
        item.status === "uploading"
          ? `${formatBytes(item.loaded)} / ${formatBytes(item.total)}${speedText}`
          : item.status === "error"
          ? item.error || "Échec de l'envoi"
          : formatBytes(item.total);

      const actionBtn =
        item.status === "uploading"
          ? `<button class="btn btn-danger btn-sm" data-cancel-q="${item.id}">Annuler</button>`
          : `<button class="btn btn-ghost btn-sm" data-remove-q="${item.id}">Retirer</button>`;

      const row = document.createElement("div");
      row.className = "queue-item";
      row.innerHTML = `
        <div class="queue-item-top">
          <span class="queue-item-name">📄 ${item.file.name}</span>
          <div class="queue-item-meta">
            <span>${progressText}</span>
            ${statusBadge}
            ${actionBtn}
          </div>
        </div>
        <div class="progress-track">
          <div class="progress-fill ${item.status === "done" ? "done" : item.status === "error" ? "error" : ""}" style="width: ${pct}%"></div>
        </div>
      `;
      list.appendChild(row);
    }
  }

  function uploadSingleItem(item) {
    return new Promise((resolve) => {
      const xhr = new XMLHttpRequest();
      item.xhr = xhr;
      item.status = "uploading";
      item.loaded = 0;
      item.speed = 0;
      let lastTime = Date.now();
      let lastLoaded = 0;
      renderUploadQueue();

      xhr.open("POST", `/api/v1/buckets/${encodeURIComponent(item.bucket)}/upload`, true);
      xhr.withCredentials = true;

      xhr.upload.onprogress = (ev) => {
        if (ev.lengthComputable) {
          item.loaded = ev.loaded;
          item.total = ev.total;
          const now = Date.now();
          const dt = (now - lastTime) / 1000;
          if (dt >= 0.25) {
            item.speed = Math.max(0, (ev.loaded - lastLoaded) / dt);
            lastTime = now;
            lastLoaded = ev.loaded;
          }
          renderUploadQueue();
        }
      };

      xhr.onload = () => {
        item.xhr = null;
        if (xhr.status >= 200 && xhr.status < 300) {
          item.status = "done";
          item.loaded = item.total;
          item.speed = 0;
        } else {
          item.status = "error";
          try {
            const parsed = JSON.parse(xhr.responseText);
            item.error = parsed.error || `HTTP ${xhr.status}`;
          } catch {
            item.error = `HTTP ${xhr.status}`;
          }
        }
        renderUploadQueue();
        resolve();
      };

      xhr.onerror = () => {
        item.xhr = null;
        item.status = "error";
        item.error = "Erreur réseau pendant l'upload";
        renderUploadQueue();
        resolve();
      };

      xhr.onabort = () => {
        item.xhr = null;
        item.status = "canceled";
        item.speed = 0;
        renderUploadQueue();
        resolve();
      };

      const fd = new FormData();
      fd.append("prefix", item.prefix);
      fd.append("file", item.file, item.file.name);
      xhr.send(fd);
    });
  }

  async function startUploadQueue() {
    if (state.isUploading) return;
    state.isUploading = true;
    renderUploadQueue();

    let uploadedAny = false;
    for (const item of state.uploadQueue) {
      if (item.status !== "pending") continue;
      await uploadSingleItem(item);
      if (item.status === "done") {
        uploadedAny = true;
        if (state.activeBucket === item.bucket) {
          await Promise.all([loadObjects(), loadFolderTree()]);
        }
      }
    }

    state.isUploading = false;
    renderUploadQueue();
    if (uploadedAny) {
      toast("Upload terminé");
    }
  }

  function classifyPreviewType(key, contentType) {
    const ct = (contentType || "").toLowerCase().split(";")[0].trim();
    const ext = (key.split(".").pop() || "").toLowerCase();

    if (ct.startsWith("image/") || ["png", "jpg", "jpeg", "gif", "webp", "svg", "bmp", "ico", "avif"].includes(ext)) {
      return "image";
    }
    if (ct.startsWith("video/") || ["mp4", "webm", "ogv", "mov"].includes(ext)) {
      return "video";
    }
    if (ct.startsWith("audio/") || ["mp3", "wav", "ogg", "flac", "m4a", "aac"].includes(ext)) {
      return "audio";
    }
    if (ct === "application/pdf" || ext === "pdf") {
      return "pdf";
    }
    if (
      ct.startsWith("text/") ||
      ct === "application/json" ||
      ct === "application/xml" ||
      ct === "application/javascript" ||
      ct === "application/x-yaml" ||
      ct === "application/toml" ||
      [
        "txt", "md", "json", "xml", "csv", "log", "yml", "yaml", "toml", "ini", "conf",
        "rs", "js", "ts", "jsx", "tsx", "py", "go", "java", "c", "cpp", "h", "hpp",
        "html", "css", "scss", "sh", "bash", "sql", "env", "dockerfile"
      ].includes(ext)
    ) {
      return "text";
    }
    return "binary";
  }

  async function openPreview(key, contentType, size) {
    const url = `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/object/download?key=${encodeURIComponent(key)}`;
    const kind = classifyPreviewType(key, contentType);

    $("preview-title").textContent = key;
    $("preview-meta").textContent = `${contentType || "application/octet-stream"} • ${formatBytes(Number(size) || 0)}`;
    $("preview-download-link").href = url;

    const body = $("preview-body");
    body.innerHTML = `<p class="muted">Chargement de l'aperçu...</p>`;
    $("modal-preview").showModal();

    if (kind === "image") {
      body.innerHTML = "";
      const img = document.createElement("img");
      img.src = url;
      img.alt = key;
      img.className = "preview-media";
      body.appendChild(img);
    } else if (kind === "video") {
      body.innerHTML = "";
      const video = document.createElement("video");
      video.src = url;
      video.controls = true;
      video.className = "preview-media";
      body.appendChild(video);
    } else if (kind === "audio") {
      body.innerHTML = "";
      const audio = document.createElement("audio");
      audio.src = url;
      audio.controls = true;
      audio.style.width = "100%";
      body.appendChild(audio);
    } else if (kind === "pdf") {
      body.innerHTML = "";
      const iframe = document.createElement("iframe");
      iframe.src = url;
      iframe.className = "preview-pdf";
      body.appendChild(iframe);
    } else if (kind === "text") {
      try {
        const res = await fetch(url, {
          credentials: "same-origin",
          headers: { Range: "bytes=0-524287" },
        });
        let text = await res.text();
        const truncated = Number(size) > 524288;
        if (!truncated && ((contentType || "").includes("json") || key.toLowerCase().endsWith(".json"))) {
          try {
            text = JSON.stringify(JSON.parse(text), null, 2);
          } catch {}
        }
        body.innerHTML = "";
        const pre = document.createElement("pre");
        pre.className = "preview-code";
        pre.textContent = truncated
          ? `${text}\n\n--- [Aperçu tronqué aux premiers 512 KB — téléchargez le fichier pour voir la suite] ---`
          : text;
        body.appendChild(pre);
      } catch (err) {
        body.innerHTML = `<p class="muted">Impossible de charger l'aperçu : ${err.message}</p>`;
      }
    } else {
      body.innerHTML = `
        <div class="preview-fallback">
          <div class="preview-fallback-icon">📦</div>
          <strong>Aperçu non disponible pour ce type de fichier</strong>
          <p class="muted">Type : <code>${contentType || "application/octet-stream"}</code> (${formatBytes(Number(size) || 0)})</p>
          <a href="${url}" target="_blank" rel="noopener" class="btn btn-primary">Télécharger le fichier</a>
        </div>
      `;
    }
  }

  function closePreview() {
    $("preview-body").innerHTML = "";
    $("modal-preview").close();
  }

  async function showVersions(key) {
    try {
      const meta = await api(
        `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/object/versions?key=${encodeURIComponent(key)}`
      );
      $("versions-key-title").textContent = key;
      const tbody = $("versions-tbody");
      tbody.innerHTML = "";
      for (const v of meta.versions) {
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td><code>${v.version_id}</code></td>
          <td>${v.is_delete_marker ? `<span class="badge danger">DeleteMarker</span>` : `<span class="badge ok">Object</span>`}</td>
          <td>${v.is_delete_marker ? "-" : formatBytes(v.size)}</td>
          <td>${formatDate(v.last_modified)}</td>
          <td class="right">
            ${!v.is_delete_marker ? `<button class="btn btn-secondary btn-sm" data-dl-ver="${v.version_id}" data-key="${key}">Télécharger</button>` : ""}
            <button class="btn btn-danger btn-sm" data-del-ver="${v.version_id}" data-key="${key}">Supprimer</button>
          </td>
        `;
        tbody.appendChild(tr);
      }
      $("modal-versions").showModal();
    } catch (e) {
      toast(e.message, "error");
    }
  }

  // Cluster / Agents / Replication / OTA
  async function loadCluster() {
    try {
      const [nRes, oRes, rRes, kRes] = await Promise.all([
        api("/api/v1/cluster/nodes"),
        api("/api/v1/cluster/ota"),
        api("/api/v1/cluster/replication"),
        api("/api/v1/cluster/infra-keys"),
      ]);
      state.clusterInfo = {
        control_port: nRes.control_port || 9002,
        cluster_token: nRes.cluster_token || "melodi-cluster-secret",
      };
      state.clusterNodes = nRes.nodes || [];

      const tbody = $("cluster-nodes-tbody");
      tbody.innerHTML = "";
      if (!nRes.nodes.length) {
        tbody.innerHTML = `<tr><td colspan="6" class="muted">Aucun agent connecté. Créez une Clé API d'infrastructure et lancez <code>melodi_agent</code>.</td></tr>`;
      } else {
        for (const n of nRes.nodes) {
          const stBadge =
            n.status === "Online"
              ? `<span class="badge ok">Online</span>`
              : n.status === "Updating"
              ? `<span class="badge warn">Updating</span>`
              : n.status === "Pending"
              ? `<span class="badge warn">En attente</span>`
              : n.status === "Revoked"
              ? `<span class="badge danger">Révoqué</span>`
              : `<span class="badge danger">Offline</span>`;
          const osPct = n.disk_total_bytes ? Math.round((n.disk_used_bytes / n.disk_total_bytes) * 100) : 0;
          const qHtml = n.quota_bytes
            ? (() => {
                const qPct = Math.min(100, Math.round((n.melodi_used_bytes / n.quota_bytes) * 100));
                const cls = qPct >= 90 ? "danger" : qPct >= 75 ? "warn" : "";
                return `${formatBytes(n.melodi_used_bytes)} / ${formatBytes(n.quota_bytes)}<div class="mini-bar"><div class="mini-bar-fill ${cls}" style="width:${qPct}%"></div></div>`;
              })()
            : `${formatBytes(n.melodi_used_bytes)} <span class="muted">(disque réel)</span>`;

          const tr = document.createElement("tr");
          tr.innerHTML = `
            <td><strong>${n.node_id}</strong><br/><span class="muted">${n.endpoint}</span></td>
            <td>${stBadge}${n.ota_status ? `<br/><span class="muted">${n.ota_status}</span>` : ""}</td>
            <td><code>v${n.version}</code></td>
            <td>${formatBytes(n.disk_free_bytes)} libre / ${formatBytes(n.disk_total_bytes)}<div class="mini-bar"><div class="mini-bar-fill ${osPct >= 90 ? "danger" : osPct >= 75 ? "warn" : ""}" style="width:${osPct}%"></div></div></td>
            <td>${qHtml}</td>
            <td class="right">
              ${n.status === "Pending" ? `<button class="btn btn-primary btn-sm" data-approve-node="${n.node_id}">Approuver</button>` : ""}
              <button class="btn btn-secondary btn-sm" data-node-quota="${n.node_id}" data-cur-quota="${n.quota_bytes || ""}">Quota</button>
              ${n.status !== "Revoked" ? `<button class="btn btn-ghost btn-sm" data-revoke-node="${n.node_id}">Révoquer</button>` : ""}
              ${n.status === "Offline" || n.status === "Revoked" ? `<button class="btn btn-danger btn-sm" data-del-node="${n.node_id}">Retirer</button>` : ""}
            </td>
          `;
          tbody.appendChild(tr);
        }
      }

      const kBody = $("infra-keys-tbody");
      kBody.innerHTML = "";
      const keys = kRes.keys || [];
      if (!keys.length) {
        kBody.innerHTML = `<tr><td colspan="6" class="muted">Aucune clé API d'infrastructure. Cliquez sur <strong>+ Clé API Infrastructure</strong> pour permettre aux serveurs de s'enregistrer automatiquement.</td></tr>`;
      } else {
        for (const k of keys) {
          const expired = k.expires_at && new Date(k.expires_at) < new Date();
          const st = k.revoked
            ? `<span class="badge danger">Révoquée</span>`
            : expired
            ? `<span class="badge warn">Expirée</span>`
            : `<span class="badge ok">Active</span>`;
          const usesTxt = k.max_uses ? `${k.uses} / ${k.max_uses}` : `${k.uses} / ∞`;
          const tr = document.createElement("tr");
          tr.innerHTML = `
            <td><strong>${k.name}</strong></td>
            <td><code>${k.key_prefix}</code></td>
            <td>${k.auto_approve ? `<span class="badge ok">Auto</span>` : `<span class="badge warn">Manuelle</span>`}</td>
            <td>${usesTxt}</td>
            <td>${st}</td>
            <td class="right">
              ${!k.revoked ? `<button class="btn btn-secondary btn-sm" data-revoke-key="${k.id}">Révoquer</button>` : ""}
              <button class="btn btn-danger btn-sm" data-del-key="${k.id}">Supprimer</button>
            </td>
          `;
          kBody.appendChild(tr);
        }
      }

      $("ota-pubkey").textContent = (oRes.public_key_hex || "").slice(0, 24) + "...";
      const otaBody = $("ota-releases-tbody");
      otaBody.innerHTML = "";
      if (!oRes.releases.length) {
        otaBody.innerHTML = `<tr><td colspan="3" class="muted">Aucune release OTA publiée.</td></tr>`;
      } else {
        for (const r of oRes.releases) {
          const tr = document.createElement("tr");
          tr.innerHTML = `
            <td><code>v${r.version}</code></td>
            <td>${formatBytes(r.size_bytes)}</td>
            <td class="right"><button class="btn btn-primary btn-sm" data-deploy-ota="${r.version}">Déployer (Rolling)</button></td>
          `;
          otaBody.appendChild(tr);
        }
      }

      $("repl-summary-text").textContent = `En attente : ${rRes.pending} • En cours : ${rRes.in_progress} • Terminées : ${rRes.completed} • Échouées : ${rRes.failed}`;
      const replBody = $("repl-jobs-tbody");
      replBody.innerHTML = "";
      if (!rRes.recent_jobs.length) {
        replBody.innerHTML = `<tr><td colspan="3" class="muted">Aucune réplication récente.</td></tr>`;
      } else {
        for (const j of rRes.recent_jobs.slice(0, 15)) {
          const cls = j.status === "Completed" ? "ok" : j.status === "Failed" ? "danger" : "warn";
          const tr = document.createElement("tr");
          tr.innerHTML = `
            <td><code>${j.source_bucket} → ${j.target_bucket}</code></td>
            <td>${j.key}</td>
            <td><span class="badge ${cls}">${j.status}</span></td>
          `;
          replBody.appendChild(tr);
        }
      }
    } catch (e) {
      toast(e.message, "error");
    }
  }

  // Dedicated Replication Monitoring & Manual Sync View
  function formatSyncSummaryToast(res) {
    const enqueued = (res.enqueued_puts || 0) + (res.enqueued_deletes || 0);
    if (enqueued === 0 && (res.skipped_pending || 0) === 0) {
      return `Déjà synchronisé (${res.already_synced || 0} objet(s) à jour)`;
    }
    const parts = [];
    if (res.enqueued_puts) parts.push(`${res.enqueued_puts} copie(s)`);
    if (res.enqueued_deletes) parts.push(`${res.enqueued_deletes} suppression(s)`);
    if (res.skipped_pending) parts.push(`${res.skipped_pending} déjà en file`);
    return `Synchronisation lancée : ${parts.join(", ")}`;
  }

  async function triggerReplicationSync(sourceBucket = null, targetBucket = null) {
    try {
      const body = {};
      if (sourceBucket) body.source_bucket = sourceBucket;
      if (targetBucket) body.target_bucket = targetBucket;
      const res = await api("/api/v1/cluster/replication/sync", {
        method: "POST",
        body: JSON.stringify(body),
      });
      toast(formatSyncSummaryToast(res));
      if (!$("view-replication").classList.contains("hidden")) {
        loadReplication();
      } else if (!$("view-cluster").classList.contains("hidden")) {
        loadCluster();
      }
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function loadReplication() {
    try {
      const rRes = await api("/api/v1/cluster/replication");
      $("repl-stat-pending").textContent = rRes.pending ?? 0;
      $("repl-stat-progress").textContent = rRes.in_progress ?? 0;
      $("repl-stat-completed").textContent = rRes.completed ?? 0;
      $("repl-stat-failed").textContent = rRes.failed ?? 0;

      const isActive = (rRes.pending || 0) > 0 || (rRes.in_progress || 0) > 0;
      $("repl-live-indicator").classList.toggle("hidden", !isActive);
      if (isActive && !state.replPollTimer) {
        state.replPollTimer = setInterval(() => {
          if (!$("view-replication").classList.contains("hidden")) {
            loadReplication();
          }
        }, 2000);
      } else if (!isActive && state.replPollTimer) {
        clearInterval(state.replPollTimer);
        state.replPollTimer = null;
      }

      const linksBody = $("repl-links-tbody");
      linksBody.innerHTML = "";
      const links = rRes.links || [];
      if (!links.length) {
        linksBody.innerHTML = `<tr><td colspan="7" class="muted">Aucun lien de réplication configuré. Ouvrez les paramètres d'un bucket pour lui associer un bucket réplica.</td></tr>`;
      } else {
        for (const l of links) {
          const pct =
            l.source_objects === 0
              ? 100
              : Math.min(100, Math.round((l.in_sync_objects / l.source_objects) * 100));
          const barCls = l.status === "Error" ? "danger" : l.status === "OutOfSync" || l.status === "Syncing" ? "warn" : "";
          const badgeMap = {
            Synced: ["ok", "Synchronisé"],
            Syncing: ["warn", "En cours..."],
            OutOfSync: ["warn", "À synchroniser"],
            Error: ["danger", "Erreur"],
            Disabled: ["", "Désactivé"],
          };
          const [bCls, bLabel] = badgeMap[l.status] || ["", l.status];
          const diffParts = [];
          if (l.missing_objects > 0) diffParts.push(`${l.missing_objects} manquant(s)`);
          if (l.extra_objects > 0) diffParts.push(`${l.extra_objects} en trop`);
          if (l.failed_jobs > 0) diffParts.push(`${l.failed_jobs} échec(s)`);
          const diffHtml = diffParts.length
            ? `<span class="badge warn">${diffParts.join(" • ")}</span>`
            : `<span class="muted">Aucun écart</span>`;

          const tr = document.createElement("tr");
          tr.innerHTML = `
            <td><code>${l.source_bucket}</code> &rarr; <code>${l.target_bucket}</code> <span class="badge warn">🔒</span></td>
            <td>
              ${l.in_sync_objects} / ${l.source_objects} objets (${pct}%)
              <div class="mini-bar"><div class="mini-bar-fill ${barCls}" style="width:${pct}%"></div></div>
            </td>
            <td>${diffHtml}</td>
            <td>${l.replicate_deletes ? `<span class="badge ok">Oui</span>` : `<span class="badge">Non</span>`}</td>
            <td><span class="badge ${bCls}">${bLabel}</span></td>
            <td>${formatDate(l.last_sync_at)}</td>
            <td class="right">
              <button class="btn btn-primary btn-sm" data-sync-source="${l.source_bucket}" data-sync-target="${l.target_bucket}">↻ Synchroniser</button>
            </td>
          `;
          linksBody.appendChild(tr);
        }
      }

      const jobsBody = $("repl-full-jobs-tbody");
      jobsBody.innerHTML = "";
      const jobs = rRes.recent_jobs || [];
      if (!jobs.length) {
        jobsBody.innerHTML = `<tr><td colspan="7" class="muted">Aucune tâche de synchronisation enregistrée.</td></tr>`;
      } else {
        for (const j of jobs) {
          const cls = j.status === "Completed" ? "ok" : j.status === "Failed" ? "danger" : "warn";
          const opBadge = j.op === "Delete" ? `<span class="badge danger">Delete</span>` : `<span class="badge ok">Put</span>`;
          const tr = document.createElement("tr");
          tr.innerHTML = `
            <td>${formatDate(j.created_at)}</td>
            <td><code>${j.source_bucket} &rarr; ${j.target_bucket}</code></td>
            <td>${opBadge}</td>
            <td><code>${j.key}</code></td>
            <td>${j.attempts}</td>
            <td><span class="badge ${cls}">${j.status}</span></td>
            <td class="muted">${j.last_error || "-"}</td>
          `;
          jobsBody.appendChild(tr);
        }
      }
    } catch (e) {
      toast(e.message, "error");
    }
  }

  // IAM Users & Policies
  async function loadUsers() {
    try {
      const [uRes, pRes] = await Promise.all([
        api("/api/v1/iam/users"),
        api("/api/v1/iam/policies"),
      ]);
      state.policies = pRes.policies;
      const tbody = $("users-tbody");
      tbody.innerHTML = "";
      if (!uRes.users.length) {
        tbody.innerHTML = `<tr><td colspan="5" class="muted">Aucun utilisateur IAM créé.</td></tr>`;
        return;
      }
      for (const u of uRes.users) {
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td><code>${u.access_key}</code></td>
          <td>${u.enabled ? `<span class="badge ok">Actif</span>` : `<span class="badge danger">Désactivé</span>`}</td>
          <td>${u.policies.map((p) => `<span class="badge">${p}</span>`).join(" ") || "-"}</td>
          <td>${formatDate(u.created_at)}</td>
          <td class="right">
            <button class="btn btn-secondary btn-sm" data-toggle-user="${u.access_key}" data-enabled="${u.enabled}">
              ${u.enabled ? "Désactiver" : "Activer"}
            </button>
            <button class="btn btn-danger btn-sm" data-del-user="${u.access_key}">Supprimer</button>
          </td>
        `;
        tbody.appendChild(tr);
      }
    } catch (e) {
      toast(e.message, "error");
    }
  }

  async function loadPolicies() {
    try {
      const { policies } = await api("/api/v1/iam/policies");
      state.policies = policies;
      const tbody = $("policies-tbody");
      tbody.innerHTML = "";
      for (const p of policies) {
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td><code>${p.name}</code></td>
          <td>${p.builtin ? `<span class="badge">Built-in</span>` : `<span class="badge ok">Custom</span>`}</td>
          <td>${p.document.Statement.length}</td>
          <td class="right">
            <button class="btn btn-secondary btn-sm" data-view-pol="${p.name}">Voir / Éditer</button>
            ${!p.builtin ? `<button class="btn btn-danger btn-sm" data-del-pol="${p.name}">Supprimer</button>` : ""}
          </td>
        `;
        tbody.appendChild(tr);
      }
    } catch (e) {
      toast(e.message, "error");
    }
  }

  // Event Listeners
  $("login-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      await api("/api/v1/login", {
        method: "POST",
        body: JSON.stringify({
          access_key: $("login-user").value.trim(),
          secret_key: $("login-pass").value,
        }),
      });
      const me = await api("/api/v1/me");
      showApp(me);
      toast("Connecté avec succès");
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("logout-btn").addEventListener("click", async () => {
    await fetch("/api/v1/logout", { method: "POST", credentials: "same-origin" });
    showLogin();
  });

  document.querySelectorAll(".nav-item").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });

  document.querySelectorAll("[data-close]").forEach((btn) => {
    btn.addEventListener("click", () => btn.closest("dialog").close());
  });

  $("refresh-dashboard").addEventListener("click", loadDashboard);
  $("open-create-bucket").addEventListener("click", async () => {
    const nRes = await api("/api/v1/cluster/nodes").catch(() => ({ nodes: [] }));
    state.clusterNodes = nRes.nodes || [];
    const list = $("new-bucket-nodes-list");
    if (!state.clusterNodes.length) {
      list.innerHTML = `<span class="muted">Aucun serveur disponible. Connectez au moins un agent.</span>`;
    } else {
      list.innerHTML = state.clusterNodes
        .map(
          (n, idx) =>
            `<label class="checkbox-field"><input type="checkbox" value="${n.node_id}" ${idx === 0 ? "checked" : ""} /><span>${n.node_id} (${formatBytes(nodeEffectiveLimitBytes(n))} max)</span></label>`
        )
        .join("");
    }
    updateBucketMaxHint("new-bucket-nodes-list", "new-bucket-max-hint", "new-bucket-quota-mb");
    $("modal-create-bucket").showModal();
  });
  $("new-bucket-nodes-list").addEventListener("change", () => {
    updateBucketMaxHint("new-bucket-nodes-list", "new-bucket-max-hint", "new-bucket-quota-mb");
  });
  $("back-to-buckets").addEventListener("click", () => switchView("buckets"));

  $("form-create-bucket").addEventListener("submit", async (e) => {
    e.preventDefault();
    const target_nodes = Array.from(
      $("new-bucket-nodes-list").querySelectorAll("input:checked")
    ).map((el) => el.value);
    if (!target_nodes.length) {
      toast("Veuillez sélectionner au moins un serveur pour ce bucket", "error");
      return;
    }
    const mbVal = $("new-bucket-quota-mb").value.trim();
    const quota_bytes = mbVal ? Number(mbVal) * 1024 * 1024 : null;
    try {
      await api("/api/v1/buckets", {
        method: "POST",
        body: JSON.stringify({
          name: $("new-bucket-name").value.trim(),
          versioning: $("new-bucket-versioning").checked,
          target_nodes,
          quota_bytes,
        }),
      });
      $("modal-create-bucket").close();
      $("new-bucket-name").value = "";
      $("new-bucket-quota-mb").value = "";
      $("new-bucket-versioning").checked = false;
      toast("Bucket créé");
      loadBuckets();
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("buckets-tbody").addEventListener("click", async (e) => {
    const open = e.target.dataset.open;
    const del = e.target.dataset.delBucket;
    const syncBucket = e.target.dataset.syncBucket;
    if (open) openBucket(open);
    if (syncBucket) {
      await triggerReplicationSync(syncBucket, null);
    }
    if (del && confirm(`Supprimer le bucket "${del}" ?`)) {
      try {
        await api(`/api/v1/buckets/${encodeURIComponent(del)}`, { method: "DELETE" });
        toast("Bucket supprimé");
        loadBuckets();
      } catch (err) {
        toast(err.message, "error");
      }
    }
  });

  $("open-bucket-settings").addEventListener("click", async () => {
    const [cfg, nRes, bRes] = await Promise.all([
      api(`/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/config`),
      api("/api/v1/cluster/nodes").catch(() => ({ nodes: [] })),
      api("/api/v1/buckets").catch(() => ({ buckets: [] })),
    ]);
    $("settings-bucket-title").textContent = state.activeBucket;
    $("settings-versioning-select").value = cfg.versioning;
    $("settings-policy-json").value = cfg.policy || "";
    $("settings-bucket-quota-mb").value = cfg.quota_bytes ? Math.round(cfg.quota_bytes / (1024 * 1024)) : "";

    state.clusterNodes = nRes.nodes || [];
    const selectedNodes = new Set(cfg.target_nodes || []);
    $("settings-target-nodes").innerHTML = state.clusterNodes.length
      ? state.clusterNodes
          .map(
            (n) =>
              `<label class="checkbox-field"><input type="checkbox" value="${n.node_id}" ${selectedNodes.has(n.node_id) ? "checked" : ""} /><span>${n.node_id} (${n.status} • ${formatBytes(nodeEffectiveLimitBytes(n))} max)</span></label>`
          )
          .join("")
      : `<span class="muted">Aucun agent enregistré</span>`;
    updateBucketMaxHint("settings-target-nodes", "settings-bucket-max-hint", "settings-bucket-quota-mb");

    const isLockedReplica = Boolean(cfg.replicated_from);
    $("settings-replica-lock-notice").classList.toggle("hidden", !isLockedReplica);
    $("settings-replica-section").classList.toggle("hidden", isLockedReplica);
    $("save-and-sync-distribution-btn").classList.toggle("hidden", isLockedReplica);
    if (isLockedReplica) {
      $("settings-replica-lock-source").textContent = cfg.replicated_from;
    }

    const existingReplicas = new Set((cfg.replica_buckets || []).map((r) => r.target_bucket));
    const otherBuckets = (bRes.buckets || []).filter((b) => b.name !== state.activeBucket);
    $("settings-replica-buckets").innerHTML = otherBuckets.length
      ? otherBuckets
          .map((b) => {
            const lockedByOther = b.replicated_from && b.replicated_from !== state.activeBucket;
            const hasOwnReplicas = (b.replica_buckets || []).length > 0;
            const disabled = lockedByOther || hasOwnReplicas;
            const note = lockedByOther
              ? ` (déjà réplica de ${b.replicated_from})`
              : hasOwnReplicas
              ? ` (bucket source actif)`
              : existingReplicas.has(b.name)
              ? ` (🔒 verrouillé en réplica)`
              : "";
            return `<label class="checkbox-field ${disabled ? "disabled" : ""}"><input type="checkbox" value="${b.name}" ${existingReplicas.has(b.name) ? "checked" : ""} ${disabled ? "disabled" : ""} /><span>${b.name}${note}</span></label>`;
          })
          .join("")
      : `<span class="muted">Créez un autre bucket pour l'associer en réplicat</span>`;

    $("modal-bucket-settings").showModal();
  });

  $("settings-target-nodes").addEventListener("change", () => {
    updateBucketMaxHint("settings-target-nodes", "settings-bucket-max-hint", "settings-bucket-quota-mb");
  });

  async function saveBucketDistribution(triggerSyncAfter = false) {
    try {
      const mbVal = $("settings-bucket-quota-mb").value.trim();
      const quota_bytes = mbVal ? Number(mbVal) * 1024 * 1024 : null;
      const target_nodes = Array.from(
        $("settings-target-nodes").querySelectorAll("input:checked")
      ).map((el) => el.value);
      if (!target_nodes.length) {
        toast("Un bucket doit être relié à au moins 1 serveur", "error");
        return;
      }
      const payload = { quota_bytes, target_nodes };
      if (!state.activeBucketLocked) {
        payload.replica_buckets = Array.from(
          $("settings-replica-buckets").querySelectorAll("input:checked")
        ).map((el) => ({ target_bucket: el.value, enabled: true, replicate_deletes: true }));
      }

      const updated = await api(`/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/distribution`, {
        method: "PUT",
        body: JSON.stringify(payload),
      });
      state.activeBucketConfig = updated;
      $("sync-active-bucket-btn").classList.toggle(
        "hidden",
        !(updated.replica_buckets && updated.replica_buckets.length > 0)
      );
      toast("Quota, sharding et réplication enregistrés");
      if (triggerSyncAfter && updated.replica_buckets && updated.replica_buckets.length > 0) {
        await triggerReplicationSync(state.activeBucket, null);
      }
    } catch (err) {
      toast(err.message, "error");
    }
  }

  $("save-distribution-btn").addEventListener("click", () => saveBucketDistribution(false));
  $("save-and-sync-distribution-btn").addEventListener("click", () => saveBucketDistribution(true));
  $("sync-active-bucket-btn").addEventListener("click", () => triggerReplicationSync(state.activeBucket, null));

  $("refresh-replication").addEventListener("click", loadReplication);
  $("sync-all-replication-btn").addEventListener("click", () => triggerReplicationSync(null, null));
  $("retry-replication-btn").addEventListener("click", async () => {
    try {
      const res = await api("/api/v1/cluster/replication/retry", { method: "POST" });
      toast(
        res.retried > 0
          ? `${res.retried} tâche(s) en échec relancée(s)`
          : "Aucune tâche en échec à relancer"
      );
      loadReplication();
    } catch (err) {
      toast(err.message, "error");
    }
  });
  $("repl-links-tbody").addEventListener("click", (e) => {
    const src = e.target.dataset.syncSource;
    const dst = e.target.dataset.syncTarget;
    if (src) triggerReplicationSync(src, dst || null);
  });
  $("cluster-sync-all-btn").addEventListener("click", () => triggerReplicationSync(null, null));
  $("cluster-open-repl-view").addEventListener("click", () => switchView("replication"));

  $("refresh-cluster").addEventListener("click", loadCluster);
  $("open-create-infra-key").addEventListener("click", () => $("modal-create-infra-key").showModal());
  $("open-ota-upload").addEventListener("click", () => $("modal-ota-upload").showModal());

  $("form-create-infra-key").addEventListener("submit", async (e) => {
    e.preventDefault();
    const maxUsesVal = $("infra-key-max-uses").value.trim();
    const expVal = $("infra-key-expires").value.trim();
    try {
      const res = await api("/api/v1/cluster/infra-keys", {
        method: "POST",
        body: JSON.stringify({
          name: $("infra-key-name").value.trim(),
          auto_approve: $("infra-key-auto-approve").checked,
          max_uses: maxUsesVal ? Number(maxUsesVal) : null,
          expires_in_hours: expVal ? Number(expVal) : null,
        }),
      });
      $("modal-create-infra-key").close();
      $("infra-key-name").value = "";
      $("infra-key-max-uses").value = "";
      $("infra-key-expires").value = "";
      const centralHost = window.location.hostname || "127.0.0.1";
      const centralPort = res.control_port || state.clusterInfo.control_port || 9002;
      $("created-infra-key-val").textContent = res.api_key;
      $("created-infra-key-cmd").value =
        `./melodi_agent --central http://${centralHost}:${centralPort} --api-key "${res.api_key}" --data-dir ./agent-data`;
      $("modal-infra-key-created").showModal();
      loadCluster();
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("copy-infra-key-cmd").addEventListener("click", async () => {
    await navigator.clipboard.writeText($("created-infra-key-cmd").value);
    toast("Commande copiée dans le presse-papiers");
  });

  $("infra-keys-tbody").addEventListener("click", async (e) => {
    const d = e.target.dataset;
    if (d.revokeKey && confirm("Révoquer cette clé API d'infrastructure ? (Les nœuds déjà enregistrés continueront de fonctionner)")) {
      await api(`/api/v1/cluster/infra-keys/${encodeURIComponent(d.revokeKey)}/revoke`, { method: "POST" });
      toast("Clé API révoquée");
      loadCluster();
    }
    if (d.delKey && confirm("Supprimer définitivement cette clé API ?")) {
      await api(`/api/v1/cluster/infra-keys/${encodeURIComponent(d.delKey)}`, { method: "DELETE" });
      toast("Clé API supprimée");
      loadCluster();
    }
  });

  $("cluster-nodes-tbody").addEventListener("click", async (e) => {
    const d = e.target.dataset;
    if (d.approveNode) {
      await api(`/api/v1/cluster/nodes/${encodeURIComponent(d.approveNode)}/approve`, { method: "POST" });
      toast(`Serveur ${d.approveNode} approuvé`);
      loadCluster();
    }
    if (d.revokeNode && confirm(`Révoquer l'accès du serveur "${d.revokeNode}" ?`)) {
      await api(`/api/v1/cluster/nodes/${encodeURIComponent(d.revokeNode)}/revoke`, { method: "POST" });
      toast(`Serveur ${d.revokeNode} révoqué`);
      loadCluster();
    }
    if (d.nodeQuota) {
      const node = state.clusterNodes.find((n) => n.node_id === d.nodeQuota);
      const physMax = node ? nodePhysicalLimitBytes(node) : 0;
      const physMaxMb = Math.floor(physMax / (1024 * 1024));
      $("quota-node-id").textContent = d.nodeQuota;
      $("node-quota-max-hint").textContent = physMax > 0
        ? `Limite physique réelle du serveur : ${formatBytes(physMax)} (${physMaxMb} Mo max)`
        : "Limite physique réelle inconnue";
      const inp = $("node-quota-mb-input");
      inp.value = d.curQuota ? Math.round(Number(d.curQuota) / (1024 * 1024)) : "";
      if (physMaxMb > 0) inp.max = String(physMaxMb);
      else inp.removeAttribute("max");
      $("modal-node-quota").showModal();
    }
    if (d.delNode && confirm(`Retirer l'agent "${d.delNode}" du cluster ?`)) {
      await api(`/api/v1/cluster/nodes/${encodeURIComponent(d.delNode)}`, { method: "DELETE" });
      toast("Agent retiré");
      loadCluster();
    }
  });

  $("form-node-quota").addEventListener("submit", async (e) => {
    e.preventDefault();
    const nodeId = $("quota-node-id").textContent;
    const mbVal = $("node-quota-mb-input").value.trim();
    const quota_bytes = mbVal ? Number(mbVal) * 1024 * 1024 : null;
    try {
      await api(`/api/v1/cluster/nodes/${encodeURIComponent(nodeId)}/quota`, {
        method: "PUT",
        body: JSON.stringify({ quota_bytes }),
      });
      $("modal-node-quota").close();
      toast("Quota serveur mis à jour");
      loadCluster();
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("form-ota-upload").addEventListener("submit", async (e) => {
    e.preventDefault();
    const file = $("ota-binary-input").files[0];
    if (!file) return;
    const fd = new FormData();
    fd.append("version", $("ota-version-input").value.trim());
    fd.append("binary", file, file.name);
    try {
      await api("/api/v1/cluster/ota/upload", { method: "POST", body: fd });
      $("modal-ota-upload").close();
      $("ota-version-input").value = "";
      $("ota-binary-input").value = "";
      toast("Release OTA signée et publiée");
      loadCluster();
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("ota-releases-tbody").addEventListener("click", async (e) => {
    const version = e.target.dataset.deployOta;
    if (version && confirm(`Déployer la version v${version} sur tous les agents en ligne ?`)) {
      try {
        const res = await api("/api/v1/cluster/ota/deploy", {
          method: "POST",
          body: JSON.stringify({ version, node_ids: [] }),
        });
        toast(`Déploiement v${version} lancé sur ${res.results.length} agent(s)`);
        loadCluster();
      } catch (err) {
        toast(err.message, "error");
      }
    }
  });

  $("save-versioning-btn").addEventListener("click", async () => {
    try {
      const status = $("settings-versioning-select").value;
      await api(`/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/versioning`, {
        method: "PUT",
        body: JSON.stringify({ status }),
      });
      $("active-bucket-versioning").textContent = status;
      toast("Versioning mis à jour");
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("save-bucket-policy-btn").addEventListener("click", async () => {
    try {
      const policy = $("settings-policy-json").value.trim() || null;
      await api(`/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/policy`, {
        method: "PUT",
        body: JSON.stringify({ policy }),
      });
      toast("Bucket policy enregistrée");
      $("modal-bucket-settings").close();
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("file-upload-input").addEventListener("change", (e) => {
    enqueueFiles(e.target.files);
    e.target.value = "";
  });

  const dz = $("dropzone");
  dz.addEventListener("dragover", (e) => { e.preventDefault(); dz.classList.add("dragover"); });
  dz.addEventListener("dragleave", () => dz.classList.remove("dragover"));
  dz.addEventListener("drop", (e) => {
    e.preventDefault();
    dz.classList.remove("dragover");
    enqueueFiles(e.dataTransfer.files);
  });

  $("start-upload-btn").addEventListener("click", startUploadQueue);

  $("clear-queue-btn").addEventListener("click", () => {
    for (const item of state.uploadQueue) {
      if (item.xhr) item.xhr.abort();
    }
    state.uploadQueue = [];
    state.isUploading = false;
    renderUploadQueue();
  });

  $("upload-queue-list").addEventListener("click", (e) => {
    const cancelId = Number(e.target.dataset.cancelQ);
    const removeId = Number(e.target.dataset.removeQ);
    if (cancelId) {
      const item = state.uploadQueue.find((x) => x.id === cancelId);
      if (item && item.xhr) item.xhr.abort();
    }
    if (removeId) {
      state.uploadQueue = state.uploadQueue.filter((x) => x.id !== removeId);
      renderUploadQueue();
    }
  });

  $("close-preview-btn").addEventListener("click", closePreview);
  $("modal-preview").addEventListener("cancel", () => {
    $("preview-body").innerHTML = "";
  });

  $("folder-tree").addEventListener("click", (e) => {
    const row = e.target.closest("[data-tree-prefix]");
    if (row) {
      openBucket(state.activeBucket, row.dataset.treePrefix);
    }
  });

  $("new-folder-btn").addEventListener("click", () => {
    const name = prompt("Nom du nouveau dossier (ex: documents ou 2026/factures) :");
    if (!name) return;
    const clean = name.trim().replace(/^\/+|\/+$/g, "");
    if (!clean) return;
    const nextPrefix = `${state.prefix}${clean}/`;
    state.folderTree = null;
    openBucket(state.activeBucket, nextPrefix);
  });

  $("objects-tbody").addEventListener("click", async (e) => {
    const d = e.target.dataset;
    if (d.prefix) openBucket(state.activeBucket, d.prefix);
    if (d.preview) openPreview(d.preview, d.ctype, d.size);
    if (d.download) {
      window.open(
        `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/object/download?key=${encodeURIComponent(d.download)}`,
        "_blank"
      );
    }
    if (d.presign) {
      try {
        const res = await api(
          `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/object/presign`,
          { method: "POST", body: JSON.stringify({ key: d.presign, expires_secs: 3600 }) }
        );
        $("presign-url-output").value = res.url;
        $("modal-presign").showModal();
      } catch (err) {
        toast(err.message, "error");
      }
    }
    if (d.versions) showVersions(d.versions);
    if (d.delObj && confirm(`Supprimer "${d.delObj}" ?`)) {
      try {
        await api(
          `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/object?key=${encodeURIComponent(d.delObj)}`,
          { method: "DELETE" }
        );
        toast("Objet supprimé");
        await Promise.all([loadObjects(), loadFolderTree()]);
      } catch (err) {
        toast(err.message, "error");
      }
    }
  });

  $("versions-tbody").addEventListener("click", async (e) => {
    const d = e.target.dataset;
    if (d.dlVer) {
      window.open(
        `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/object/download?key=${encodeURIComponent(d.key)}&version_id=${encodeURIComponent(d.dlVer)}`,
        "_blank"
      );
    }
    if (d.delVer && confirm(`Supprimer définitivement la version ${d.delVer} ?`)) {
      try {
        await api(
          `/api/v1/buckets/${encodeURIComponent(state.activeBucket)}/object?key=${encodeURIComponent(d.key)}&version_id=${encodeURIComponent(d.delVer)}`,
          { method: "DELETE" }
        );
        toast("Version supprimée");
        $("modal-versions").close();
        loadObjects();
      } catch (err) {
        toast(err.message, "error");
      }
    }
  });

  $("copy-presign-btn").addEventListener("click", async () => {
    await navigator.clipboard.writeText($("presign-url-output").value);
    toast("URL copiée dans le presse-papiers");
  });

  $("open-create-user").addEventListener("click", async () => {
    if (!state.policies.length) {
      const pRes = await api("/api/v1/iam/policies");
      state.policies = pRes.policies;
    }
    const list = $("new-user-policies-list");
    list.innerHTML = state.policies
      .map(
        (p) =>
          `<label class="checkbox-field"><input type="checkbox" value="${p.name}" /><span>${p.name}</span></label>`
      )
      .join("");
    $("modal-create-user").showModal();
  });

  $("form-create-user").addEventListener("submit", async (e) => {
    e.preventDefault();
    const policies = Array.from(
      $("new-user-policies-list").querySelectorAll("input:checked")
    ).map((el) => el.value);
    try {
      const created = await api("/api/v1/iam/users", {
        method: "POST",
        body: JSON.stringify({
          access_key: $("new-user-ak").value.trim() || null,
          secret_key: $("new-user-sk").value.trim() || null,
          policies,
        }),
      });
      $("modal-create-user").close();
      $("new-user-ak").value = "";
      $("new-user-sk").value = "";
      $("created-ak").textContent = created.access_key;
      $("created-sk").textContent = created.secret_key;
      $("modal-user-created").showModal();
      loadUsers();
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("users-tbody").addEventListener("click", async (e) => {
    const d = e.target.dataset;
    if (d.toggleUser) {
      await api(`/api/v1/iam/users/${encodeURIComponent(d.toggleUser)}`, {
        method: "PATCH",
        body: JSON.stringify({ enabled: d.enabled !== "true" }),
      });
      toast("Statut mis à jour");
      loadUsers();
    }
    if (d.delUser && confirm(`Supprimer l'utilisateur "${d.delUser}" ?`)) {
      await api(`/api/v1/iam/users/${encodeURIComponent(d.delUser)}`, { method: "DELETE" });
      toast("Utilisateur supprimé");
      loadUsers();
    }
  });

  $("open-create-policy").addEventListener("click", () => {
    $("new-policy-name").value = "";
    $("new-policy-name").readOnly = false;
    $("new-policy-doc").value = JSON.stringify(
      {
        Version: "2012-10-17",
        Statement: [
          {
            Effect: "Allow",
            Action: ["s3:GetObject", "s3:ListBucket"],
            Resource: ["arn:aws:s3:::my-bucket", "arn:aws:s3:::my-bucket/*"],
          },
        ],
      },
      null,
      2
    );
    $("modal-create-policy").showModal();
  });

  $("form-create-policy").addEventListener("submit", async (e) => {
    e.preventDefault();
    const name = $("new-policy-name").value.trim();
    const document = $("new-policy-doc").value.trim();
    try {
      await api(`/api/v1/iam/policies/${encodeURIComponent(name)}`, {
        method: "PUT",
        body: JSON.stringify({ document }),
      });
      $("modal-create-policy").close();
      toast("Policy enregistrée");
      loadPolicies();
    } catch (err) {
      toast(err.message, "error");
    }
  });

  $("policies-tbody").addEventListener("click", async (e) => {
    const d = e.target.dataset;
    if (d.viewPol) {
      const p = state.policies.find((x) => x.name === d.viewPol);
      if (p) {
        $("new-policy-name").value = p.name;
        $("new-policy-name").readOnly = p.builtin;
        $("new-policy-doc").value = JSON.stringify(p.document, null, 2);
        $("modal-create-policy").showModal();
      }
    }
    if (d.delPol && confirm(`Supprimer la policy "${d.delPol}" ?`)) {
      try {
        await api(`/api/v1/iam/policies/${encodeURIComponent(d.delPol)}`, { method: "DELETE" });
        toast("Policy supprimée");
        loadPolicies();
      } catch (err) {
        toast(err.message, "error");
      }
    }
  });

  // Boot check
  api("/api/v1/me")
    .then(showApp)
    .catch(showLogin);
})();
