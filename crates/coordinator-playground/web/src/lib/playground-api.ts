export interface ConsoleSession {
  id: string;
}

export interface UploadedFile {
  id: string;
  fileName: string;
  tableName: string;
  command: string;
}

export interface ListedFile {
  fileName: string;
  size: number;
}

async function error(response: Response): Promise<never> {
  const message = await response.text();
  throw new Error(message.trim() || `CoordinatorDB request failed (${response.status}).`);
}

async function expectOk(response: Response): Promise<Response> {
  if (!response.ok) return error(response);
  return response;
}

export async function openConsole(id: string | null): Promise<ConsoleSession> {
  const response = await fetch("/play/session", {
    method: "POST",
    headers: id ? { "X-CoordinatorDB-Session": id } : {},
  });
  return (await expectOk(response)).json();
}

export async function closeConsole(id: string): Promise<void> {
  if (!id) return;
  await expectOk(await fetch(`/play/session/${encodeURIComponent(id)}`, { method: "DELETE" }));
}

export async function uploadFile(file: File, name: string): Promise<UploadedFile> {
  const response = await fetch(`/play/files?name=${encodeURIComponent(name)}`, {
    method: "POST",
    headers: { "Content-Type": "application/octet-stream" },
    body: file,
  });
  return (await expectOk(response)).json();
}

export async function listFiles(): Promise<ListedFile[]> {
  const response = await expectOk(await fetch("/play/files"));
  return response.json();
}

export async function dropFile(name: string): Promise<void> {
  await expectOk(await fetch(`/play/files?name=${encodeURIComponent(name)}`, { method: "DELETE" }));
}

export async function dropFiles(): Promise<void> {
  await expectOk(await fetch("/play/files", { method: "DELETE" }));
}

export async function downloadFile(name: string): Promise<Blob> {
  const response = await expectOk(await fetch(`/play/files/content?name=${encodeURIComponent(name)}`));
  return response.blob();
}
