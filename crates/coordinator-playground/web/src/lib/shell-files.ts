import type { ShellFileHost } from "../types/shell";
import { dropFile, dropFiles, downloadFile, listFiles, uploadFile } from "./playground-api";

interface ImportFile {
  file: File;
  name: string;
}

export interface ShellFiles {
  add: () => void;
  list: () => void;
  drop: (name: string) => void;
  dropAll: () => void;
  download: (name: string) => void;
  dispose: () => void;
}

function chooseFiles(): Promise<ImportFile[]> {
  return new Promise((resolve) => {
    const picker = document.createElement("input");
    picker.type = "file";
    picker.multiple = true;
    picker.oncancel = () => resolve([]);
    picker.onchange = () => resolve(Array.from(picker.files ?? [], (file) => ({ file, name: file.name })));
    picker.click();
  });
}

async function readEntry(entry: FileSystemEntry, prefix = ""): Promise<ImportFile[]> {
  const name = prefix + entry.name;
  if (entry.isFile) {
    const file = await new Promise<File>((resolve, reject) => (entry as FileSystemFileEntry).file(resolve, reject));
    return [{ file, name }];
  }
  const reader = (entry as FileSystemDirectoryEntry).createReader();
  const files: ImportFile[] = [];
  for (;;) {
    const batch = await new Promise<FileSystemEntry[]>((resolve, reject) => reader.readEntries(resolve, reject));
    if (!batch.length) return files;
    for (const child of batch) files.push(...await readEntry(child, name + "/"));
  }
}

function listedName(name: string) {
  return Array.from(name, (char) => char < " " || char === "\x7f" ? "" : char).join("");
}

export function installShellFiles(element: HTMLElement, host: ShellFileHost): ShellFiles {
  let active = true;
  let busy = false;

  const print = (line: string) => host.write(line + "\r\n");
  async function action(operation: () => Promise<void>) {
    if (busy) return;
    busy = true;
    try {
      await operation();
    } catch (error) {
      if (active) print("Error: " + (error instanceof Error ? error.message : String(error)));
    } finally {
      if (active) {
        busy = false;
        host.resume();
      }
    }
  }

  function render(files: Awaited<ReturnType<typeof listFiles>>) {
    if (!files.length) return;
    const width = Math.max(...files.map(({ fileName }) => listedName(fileName).length)) + 4;
    const columns = Math.max(1, Math.floor(host.cols() / width));
    const links = files.map(({ fileName }) => {
      const text = listedName(fileName);
      const name = encodeURIComponent(fileName);
      const link = (path: string, label: string) => `\x1b]8;;${location.origin}/${host.linkToken}/${path}/${name}\x07${label}\x1b]8;;\x07`;
      return link("drop", "\x1b[90m✕\x1b[0m") + " " + link("download", text) + " ".repeat(width - text.length - 2);
    });
    for (let i = 0; i < links.length; i += columns) print(links.slice(i, i + columns).join("").trimEnd());
  }

  async function register(files: ImportFile[]) {
    let failed = 0;
    const commands: string[] = [];
    const registered: string[] = [];
    for (const { file, name } of files) {
      try {
        const uploaded = await uploadFile(file, name);
        if (!active) return;
        print(`Registered: ${listedName(uploaded.fileName)} (${file.size} bytes)`);
        print(`Creating table from: ${listedName(uploaded.fileName)}`);
        commands.push(uploaded.command);
        registered.push(uploaded.fileName);
      } catch (error) {
        failed++;
        print(`Import failed for ${listedName(name)}: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
    if (commands.length) render(await listFiles());
    if (commands.length && !host.run(commands.join("\n"))) {
      await Promise.all(registered.map((name) => dropFile(name)));
      failed += registered.length;
      print("Error: The CoordinatorDB console is not connected.");
    } else if (files.length > 1) {
      print(`Import finished: ${commands.length} submitted, ${failed} failed.`);
    }
  }

  const add = () => void action(async () => register(await chooseFiles()));
  const list = () => void action(async () => {
    const files = await listFiles();
    if (!files.length) print("No files registered.");
    else render(files);
  });
  const dropAll = () => void action(async () => {
    await dropFiles();
    print("All files dropped. Created tables are unchanged.");
  });
  const drop = (name: string) => void action(async () => {
    await dropFile(name);
    print(`Dropped: ${listedName(name)}. Created tables are unchanged.`);
    render(await listFiles());
  });
  const download = (name: string) => void action(async () => {
    const blob = await downloadFile(name);
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = name.split("/").pop() || name;
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 0);
    print(`Downloaded: ${listedName(name)} (${blob.size} bytes)`);
  });

  function dragOver(event: DragEvent) {
    event.preventDefault();
  }
  async function dropFilesIntoConsole(event: DragEvent) {
    event.preventDefault();
    if (!host.canDrop() || busy || !event.dataTransfer) return;
    const transfer = event.dataTransfer;
    const entries = Array.from(transfer.items, (item) => item.webkitGetAsEntry?.()).filter((entry) => !!entry);
    const plain = Array.from(transfer.files, (file) => ({ file, name: file.name }));
    try {
      const files = entries.length ? (await Promise.all(entries.map((entry) => readEntry(entry)))).flat() : plain;
      if (active && files.length) void action(async () => register(files));
    } catch (error) {
      if (active) print("Error: " + (error instanceof Error ? error.message : String(error)));
    }
  }
  element.addEventListener("dragover", dragOver);
  element.addEventListener("drop", dropFilesIntoConsole);

  return {
    add,
    list,
    drop,
    dropAll,
    download,
    dispose: () => {
      active = false;
      element.removeEventListener("dragover", dragOver);
      element.removeEventListener("drop", dropFilesIntoConsole);
    },
  };
}
