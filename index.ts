import dotenv from "dotenv";
import axios from "axios";
import fs from "fs";
import path from "path";
import { parse } from "csv-parse/sync";
import FormData from "form-data";
import pLimit from "p-limit";

dotenv.config();

const sourceToken = Buffer.from(
  `${process.env.sourceAPIkey}:${process.env.sourcePassword}`
).toString("base64");

const destToken = Buffer.from(
  `${process.env.destinationAPIkey}:${process.env.testPassword}`
).toString("base64");

const sourceAPI = axios.create({
  baseURL: process.env.sourceDomain,
  headers: {
    Authorization: `Basic ${sourceToken}`,
  },
});

const destApi = axios.create({
  baseURL: process.env.destinationDomain2,
  headers: {
    Authorization: `Basic ${destToken}`,
  },
});

const destChannelApi = axios.create({
  baseURL: process.env.destinationDomain,
  headers: {
    Authorization: `Basic ${destToken}`,
  },
});

const groupMapping = loadMapping("group_mapping.csv");
const requesterMapping = loadMapping("requester_mapping.csv");
const responderMapping = loadMapping("responder_mapping.csv");

function loadMapping(csvFile: string): Record<string, string> {
  const filePath = path.join("data", csvFile);

  if (!fs.existsSync(filePath)) {
    throw new Error(`Mapping file not found: ${filePath}`);
  }

  const content = fs.readFileSync(filePath, "utf8");

  const records = parse(content, {
    columns: true,
    skip_empty_lines: true,
    trim: true,
  }) as Array<{ old: string; new: string }>;

  const map: Record<string, string> = {};

  for (const row of records) {
    if (!row.old || !row.new) continue;
    map[row.old] = row.new;
  }

  return map;
}

function loadChunkedJson(folder: string, baseName: string) {
  const dir = path.join("results", folder);
  if (!fs.existsSync(dir)) return [];

  const allFiles = fs
    .readdirSync(dir)
    .filter((f) => f.startsWith(baseName) && f.endsWith(".json"));

  let result: any[] = [];

  for (const file of allFiles) {
    const fullPath = path.join(dir, file);
    const content = fs.readFileSync(fullPath, "utf8");
    try {
      const parsed = JSON.parse(content);
      if (Array.isArray(parsed)) result = result.concat(parsed);
    } catch {}
  }

  return result;
}

function saveJsonArray(folder: string, baseName: string, arr: any[]) {
  const dir = path.join("results", folder);

  if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });

  // Delete OLD files for this baseName (clean previous runs)
  const oldFiles = fs.readdirSync(dir).filter((f) => f.startsWith(baseName));
  for (const file of oldFiles) {
    fs.unlinkSync(path.join(dir, file));
  }

  const CHUNK_SIZE = 100;
  const totalChunks = Math.ceil(arr.length / CHUNK_SIZE);

  for (let i = 0; i < totalChunks; i++) {
    const chunk = arr.slice(i * CHUNK_SIZE, (i + 1) * CHUNK_SIZE);
    const file = path.join(dir, `${baseName}_${i + 1}.json`);
    fs.writeFileSync(file, JSON.stringify(chunk, null, 2));
  }
}

function wait(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function safePost(
  url: string,
  payload: any,
  maxRetries = 5
): Promise<any> {
  let attempts = 0;
  while (attempts < maxRetries) {
    try {
      return await destChannelApi.post(url, payload);
    } catch (err: any) {
      const status = err?.response?.status;

      // Not a 429 → error out immediately
      if (status !== 429) throw err;

      // Handle rate limit
      const retryHeader = err.response.headers["retry-after"];
      const retrySeconds = retryHeader ? parseInt(retryHeader, 10) : 5;

      const totalWait = (retrySeconds + 10) * 1000;

      console.log(
        `⚠ Rate limit (429). Waiting ${totalWait / 1000}s before retry...`
      );

      await wait(totalWait);

      attempts++;
    }
  }

  throw new Error("Max retries reached for endpoint: " + url);
}

function getMappedGroup(oldId: number | string | null): string | null {
  if (!oldId) return null;
  return groupMapping[String(oldId)] ?? null;
}

async function getMappedRequester(oldId: number | string | null) {
  try {
    if (!oldId) return null;
    const requesterId = requesterMapping[String(oldId)]?.trim();
    if (requesterId) {
      return requesterId;
    }
    const sourceRequester = (await sourceAPI.get(`/contacts/${oldId}`)).data;
    let searchResponse;
    let searchUrl = "/contacts";
    if (sourceRequester.email) {
      searchUrl = `/contacts?email=${encodeURIComponent(
        sourceRequester.email
      )}`;
    } else if (sourceRequester.phone) {
      searchUrl = `/contacts?phone=${encodeURIComponent(
        sourceRequester.phone
      )}`;
    } else if (sourceRequester.mobile) {
      searchUrl = `/contacts?mobile=${encodeURIComponent(
        sourceRequester.mobile
      )}`;
    } else {
      searchUrl = `/contacts?unique_external_id=${sourceRequester.facebook_id}`;
    }
    searchResponse = await destApi.get(searchUrl);
    if (searchResponse.data.length > 0) {
      return searchResponse.data[0].id;
    } else {
      if (sourceRequester.facebook_id) {
        sourceRequester["unique_external_id"] = sourceRequester.facebook_id;
        delete sourceRequester.facebook_id;
      }

      if (
        !sourceRequester.email &&
        !sourceRequester.phone &&
        !sourceRequester.mobile &&
        !sourceRequester.facebook_id
      ) {
        sourceRequester["email"] = "unknown@gmail.com";
      }
      // Remove fields you do NOT want
      const removeKeys = new Set([
        "id",
        "created_at",
        "updated_at",
        "custom_fields",
        "preferred_source",
        "twitter_profile_status",
        "active",
        "avatar",
      ]);
      const filteredObject: Record<string, any> = {};

      for (const key in sourceRequester) {
        if (!Object.prototype.hasOwnProperty.call(sourceRequester, key))
          continue;

        const value = sourceRequester[key];

        if (removeKeys.has(key)) continue;

        if (
          value === null ||
          value === undefined ||
          value === "" ||
          Array.isArray(value)
        ) {
          continue;
        }

        filteredObject[key] = value;
      }

      const createResponse = await destApi.post(`/contacts`, filteredObject);
      const newContactId = createResponse.data.id;
      // appendMappingToCsv(
      //   "responder_mapping.csv",
      //   userId,
      //   newContactId,
      //   requesterMapping
      // );
      return newContactId;
    }
  } catch (error) {
    console.log(error.response.data);
    return null;
  }
}

async function getMappedResponder(oldId: number | string | null) {
  if (!oldId) return null;
  try {
    const responderId = responderMapping[String(oldId)]?.trim();
    if (responderId) {
      return responderId;
    }
    const sourceResponder = (await sourceAPI.get(`/agents/${oldId}`)).data;
    const destResponder = await destApi.get(
      `$/agents?email=${sourceResponder.contact.email}`
    );

    if (destResponder.data.length === 0) {
      return process.env.fixedResponderId;
    }
    return destResponder.data[0].id;
  } catch (error) {
    console.log("No agent found falling to default data");
    return process.env.fixedResponderId;
  }
}

async function fetchLiveTicket(ticketId: number) {
  try {
    const res = await sourceAPI.get(
      `/tickets/${ticketId}?include=conversations`
    );
    return res.data;
  } catch (error) {
    console.log(`✖ Failed to fetch fresh ticket: ${ticketId}`);
    return null;
  }
}

function ensureDir(dir: string) {
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

async function processAttachment(
  ticketId: number,
  url: string,
  filename: string,
  folderName: string
) {
  const folder = path.join(folderName, String(ticketId));
  ensureDir(folder);

  const filePath = path.join(folder, filename);

  try {
    const res = await axios.get(url, { responseType: "arraybuffer" });
    fs.writeFileSync(filePath, res.data);

    const fileData = fs.readFileSync(filePath);
    const base64 = fileData.toString("base64");

    return {
      file: base64,
      filename: filename,
    };
  } catch (err) {
    console.log(`✖ Failed note attachment: ${filename}`);
    return null;
  }
}

function toPositiveInt(value: any): number | null {
  const num = Number(value);
  if (Number.isInteger(num) && num > 0) return num;
  return null;
}

function appendMappingToCsv(
  csvFile: string,
  oldId: string | number,
  newId: string | number,
  inMemoryMap?: Record<string, string>
) {
  const filePath = path.join("data", csvFile);
  const oldStr = String(oldId);
  const newStr = String(newId);

  try {
    ensureDir(path.dirname(filePath));

    if (!fs.existsSync(filePath)) {
      fs.writeFileSync(filePath, "old,new\n", { encoding: "utf8" });
    }

    const line = `${oldStr},${newStr}\n`;
    fs.appendFileSync(filePath, line, { encoding: "utf8" });

    if (inMemoryMap) {
      inMemoryMap[oldStr] = newStr;
    }

    console.log(`✔ Mapping appended: ${csvFile} → ${oldStr} -> ${newStr}`);
  } catch (err) {
    console.error(`✖ Failed to append mapping to ${csvFile}:`, err);
  }
}

async function getContacId(userId: number) {
  try {
    return (
      (await getMappedRequester(userId)) || (await getMappedResponder(userId))
    );
  } catch (error) {
    console.log("⚠User no found source moving to fall back data");
    return process.env.fixedResponderId;
  }
}

async function runMigration() {
  console.log("✔ Starting ticket migration...");
  const limit = pLimit(100);
  const noteLimit = pLimit(50);
  const folderPath = path.join(__dirname, "tickets");
  const jsonFiles = fs
    .readdirSync(folderPath)
    .filter((file) => file.endsWith(".json"));

  let totalTickets = 0;
  let success = 0,
    failure = 0;
  for (const file of jsonFiles) {
    console.log(
      `================================ Migration of ${file} ============================================`
    );
    const fullPath = path.join(folderPath, file);
    const raw = fs.readFileSync(fullPath, "utf8");

    const tickets: any[] = JSON.parse(raw);
    totalTickets = totalTickets + tickets.length;
    const successList = loadChunkedJson("success", "success");
    const failedList = loadChunkedJson("failed", "failed");
    const failedNotesList = loadChunkedJson("failedNotes", "failedNotes");
    const notesList = loadChunkedJson("notes", "notes");
    const ticketsPromise = tickets.map((wrapper) =>
      limit(async () => {
        const ticket = wrapper.helpdesk_ticket;
        const help = ticket;
        const oldId = ticket.display_id;
        if (successList.some((t) => t.oldId === oldId)) {
          console.log(`⏩ Skipped (already migrated): ${oldId}`);
          return;
        }

        if (failedList.some((t) => t.display_id === oldId)) {
          console.log(`⏩ Skipped (previous failure): ${oldId}`);
          return;
        }

        try {
          const mappedGroup = getMappedGroup(help.group_id);
          const mappedRequester = await getMappedRequester(help.requester_id);
          const mappedResponder = await getMappedResponder(help.responder_id);
          const cf = help.custom_field;
          const custom_fields = {
            cf_reference_number: cf?.cf_internal_lemax_ref_580265 ?? null,
            cf_category: cf?.cf_catergory_580265 ?? null,
            cf_subcategory: cf?.cf_subcatergory_580265 ?? null,
            cf_topic: cf?.cf_detail_580265 ?? null,
            cf_tour_code: cf?.cf_tour_code_580265 ?? null,
            cf_tour_name: cf?.cf_tour_name_580265 ?? null,
            cf_contact_form: cf?.cf_contact_form_580265 ?? null,
            cf_old_ticket_id: help.display_id ?? null,
          };

          const liveTicket = await fetchLiveTicket(help.display_id);
          const attachmentPayload: any[] = [];

          if (liveTicket?.attachments?.length > 0) {
            for (const att of liveTicket.attachments) {
              const processed = await processAttachment(
                help.display_id,
                att.attachment_url,
                att.name,
                "attachments"
              );

              if (processed) {
                attachmentPayload.push({
                  name: processed.filename,
                  content: processed.file,
                  content_type: att.content_type,
                });
              }
            }
          }
          const tags = ["Full Migration", ...help.tags];

          const groupId = toPositiveInt(mappedGroup);
          const requesterId = toPositiveInt(mappedRequester);
          const responderId = toPositiveInt(mappedResponder);

          const form = new FormData();
          form.append("subject", help.subject || "");
          form.append("description", help.description_html || "");
          form.append("source", String(2));
          form.append("status", String(help.status));

          if (groupId !== null) form.append("group_id", String(groupId));
          if (requesterId !== null)
            form.append("requester_id", String(requesterId));
          if (responderId !== null)
            form.append("responder_id", String(responderId));

          const isValidDate = (date: any) => !!date && !isNaN(Date.parse(date));

          if (isValidDate(help.created_at))
            form.append("created_at", help.created_at);
          if (isValidDate(help.updated_at))
            form.append("updated_at", help.updated_at);
          if (isValidDate(help.closed_at))
            form.append("closed_at", help.closed_at);

          for (const attachment of attachmentPayload) {
            if (!attachment?.content || !attachment?.name) continue;

            const buffer = Buffer.from(attachment.content, "base64");

            form.append("attachments[]", buffer, {
              filename: attachment.name,
              contentType:
                attachment.content_type || "application/octet-stream",
            });
          }

          for (const cfKey of Object.keys(custom_fields)) {
            form.append(`custom_fields[${cfKey}]`, custom_fields[cfKey]);
          }

          for (const tag of tags) {
            form.append("tags[]", tag);
          }

          const response = await safePost("/tickets", form);
          const notePayload = {
            notes: liveTicket?.conversations || [],
            oldId: help.display_id,
            newId: response.data.id,
          };
          notesList.push(notePayload);
          saveJsonArray("notes", "notes", notesList);

          const liveNotes = liveTicket?.conversations || [];
          const failedNotes: any[] = [];
          for (const note of liveNotes) {
            try {
              const noteAttachments: any[] = [];
              if (note.attachments?.length > 0) {
                for (const att of note.attachments) {
                  const processed = await processAttachment(
                    help.display_id,
                    att.attachment_url,
                    att.name,
                    "notes"
                  );

                  if (processed) {
                    noteAttachments.push({
                      name: processed.filename,
                      content: processed.file,
                      content_type: att.content_type,
                    });
                  }
                }
              }
              const notesForm = new FormData();

              const responder = await getContacId(note.user_id);

              notesForm.append("body", note.body || "");
              notesForm.append("private", "true");
              notesForm.append("user_id", String(responder));
              notesForm.append("created_at", note.created_at);
              notesForm.append("updated_at", note.updated_at);

              if (noteAttachments.length > 0) {
                for (const att of noteAttachments) {
                  if (!att || (!att.file && !att.content)) continue;

                  const base64 = att.file ?? att.content;
                  if (!base64 || !att.name) continue;

                  const fileBuffer = Buffer.from(base64, "base64");
                  notesForm.append("attachments[]", fileBuffer, att.name);
                }
              }
              await safePost(`/tickets/${response.data.id}/notes`, notesForm);
            } catch (err) {
              failedNotes.push({
                note: note,
                error: err?.response?.data || err,
              });
            }
          }
          if (failedNotes.length > 0) {
            failedNotesList.push({
              oldTicketId: oldId,
              newTicketId: response.data.id,
              failed: failedNotes,
            });
            saveJsonArray("failedNotes", "failedNotes", failedNotesList);
          }

          console.log(`✔ Migrated Ticket ${help.id} → New:${response.data.id}`);
          successList.push({ oldId: help.display_id, newId: response.data.id });
          if (success < successList.length) success = successList.length;
          saveJsonArray("success", "success", successList);
        } catch (error) {
          console.log(error?.response?.data || error);
          console.log(`✖ Failed Ticket ${ticket.id}`);
          help["error"] = error;
          failedList.push(help);
          if (failure < failedList.length) failure = failedList.length;

          saveJsonArray("failed", "failed", failedList);
        }
      })
    );

    await Promise.all(ticketsPromise);

    // Delete the folders of attachments and notes after migration
    const deleteFolderRecursive = (folderPath: string) => {
      if (fs.existsSync(folderPath)) {
        fs.readdirSync(folderPath).forEach((file) => {
          const curPath = path.join(folderPath, file);
          if (fs.lstatSync(curPath).isDirectory()) {
            deleteFolderRecursive(curPath);
          } else {
            fs.unlinkSync(curPath);
          }
        });
        fs.rmdirSync(folderPath);
      }
    };

    const attachmentsPath = path.join(__dirname, "attachments");
    const notesPath = path.join(__dirname, "notes");

    deleteFolderRecursive(attachmentsPath);
    deleteFolderRecursive(notesPath);
    console.log(
      `✔ Migration completed for ${file}. Failed list saved to failed.json`
    );
  }
  console.log(
    `Analysis\nTotal:${totalTickets}\nSucess:${success}\nFailure:${failure}`
  );
}
runMigration();
