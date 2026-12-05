const changes = new EventSource("/esbuild");
changes.addEventListener("change", (event) => {
  const { added, removed, updated } = JSON.parse(event.data);
  const stylesheet = document.querySelector('link[rel="stylesheet"]');
  if (stylesheet && !added.length && !removed.length && updated.length === 1 &&
      updated[0] === new URL(stylesheet.href).pathname) {
    stylesheet.href = updated[0] + "?t=" + Date.now();
    return;
  }
  location.reload();
});
