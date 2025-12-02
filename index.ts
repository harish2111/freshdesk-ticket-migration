import dotenv from "dotenv";
import axios from "axios";
import fs from "fs";
import path from "path";
import { parse } from "csv-parse/sync";
import FormData from "form-data";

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

const destAPI = axios.create({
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

function loadJsonArray(filePath: string): any[] {
  if (!fs.existsSync(filePath)) return [];
  try {
    const content = fs.readFileSync(filePath, "utf8");
    return JSON.parse(content);
  } catch {
    return [];
  }
}

function saveJsonArray(filePath: string, arr: any[]) {
  fs.writeFileSync(filePath, JSON.stringify(arr, null, 2));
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
      return await destAPI.post(url, payload);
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

function getMappedRequester(oldId: number | string | null): string | null {
  if (!oldId) return null;
  return requesterMapping[String(oldId)]?.trim() || process.env.fixedContactId!;
}

function getMappedResponder(oldId: number | string | null): string | null {
  if (!oldId) return null;
  return (
    responderMapping[String(oldId)]?.trim() || process.env.fixedResponderId!
  );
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
async function processTicketAttachment(
  ticketId: number,
  url: string,
  filename: string
) {
  const folder = path.join("attachments", String(ticketId));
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
    console.log(`✖ Failed ticket attachment: ${filename}`);
    return null;
  }
}

async function processNoteAttachment(
  ticketId: number,
  url: string,
  filename: string
) {
  const folder = path.join("notes", String(ticketId));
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
    // const mappedResponder = getMappedResponder(userId);
    // if (mappedResponder) {
    //   return mappedResponder;
    // }
    // const mappedRequester = getMappedRequester(userId);
    // if (mappedRequester) {
    //   return mappedRequester;
    // }
    const sourceRequester = (await sourceAPI.get(`/contacts/${userId}`)).data;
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
    } else {
      searchUrl = `/contacts?unique_external_id=${sourceRequester.unique_external_id}`;
    }
    searchResponse = await destAPI.get(searchUrl);
    if (searchResponse.data.length > 0) {
      return searchResponse.data[0].id;
    } else {
      const createPayload = {
        ...sourceRequester,
      };

      let filteredObject: Record<string, any> = {};

      for (const key in createPayload) {
        if (createPayload.hasOwnProperty(key)) {
          const value = createPayload[key];
          if (
            value !== null &&
            value !== undefined &&
            value !== "" &&
            !Array.isArray(value)
          ) {
            filteredObject[key] = value;
          }
        }
      }

      delete filteredObject.id;
      delete filteredObject.created_at;
      delete filteredObject.updated_at;
      delete filteredObject.custom_fields;
      delete filteredObject.preferred_source;

      const createResponse = await destAPI.post("/contacts", filteredObject);
      const newContactId = createResponse.data.id;
      // appendMappingToCsv(
      //   "responder_mapping.csv",
      //   userId,
      //   newContactId,
      //   responderMapping
      // );
      return newContactId;
    }
  } catch (error) {
    try {
      const sourceResponder = (await sourceAPI.get(`/agents/${userId}`)).data;
      const destResponder = await axios.get(
        `${process.env.destinationDomain2}/agents?email=${sourceResponder.contact.email}`,
        {
          headers: {
            Authorization: `Basic ${destToken}`,
          },
        }
      );

      if (destResponder.data.length === 0) {
        return process.env.fixedResponderId;
      }
      return destResponder.data[0].id;
    } catch (error) {
      console.log(error);
      console.log("⚠User no found source moving to fall back data");
      return process.env.fixedContactId;
    }
  }
}

async function runMigration() {
  console.log("✔ Starting ticket migration...");
  const folderPath = path.join(__dirname, "tickets");
  const jsonFiles = fs
    .readdirSync(folderPath)
    .filter((file) => file.endsWith(".json"));

  for (const file of jsonFiles) {
    console.log(file);
    const fullPath = path.join(folderPath, file);
    const raw = fs.readFileSync(fullPath, "utf8");

    const tickets: any[] = JSON.parse(raw);
    const successList = loadJsonArray("results/success.json");
    const failedList = loadJsonArray("results/failed.json");

    for (const wrapper of tickets.slice(0, 1)) {
      const ticket = wrapper.helpdesk_ticket;
      const help = ticket;
      const oldId = ticket.display_id;
      if (successList.some((t) => t.oldId === oldId)) {
        console.log(`⏩ Skipped (already migrated): ${oldId}`);
        continue;
      }

      if (failedList.some((t) => t.display_id === oldId)) {
        console.log(`⏩ Skipped (previous failure): ${oldId}`);
        continue;
      }

      try {
        const mappedGroup = getMappedGroup(help.group_id);
        const mappedRequester = getMappedRequester(help.requester_id);
        const mappedResponder = getMappedResponder(help.responder_id);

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
            const processed = await processTicketAttachment(
              help.display_id,
              att.attachment_url,
              att.name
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
            contentType: attachment.content_type || "application/octet-stream",
          });
        }

        for (const cfKey of Object.keys(custom_fields)) {
          form.append(`custom_fields[${cfKey}]`, custom_fields[cfKey]);
        }

        for (const tag of tags) {
          form.append("tags[]", tag);
        }

        const response = await safePost("/tickets", form);
        const liveNotes = liveTicket?.conversations || [];
        for (const note of liveNotes) {
          const noteAttachments: any[] = [];

          if (note.attachments?.length > 0) {
            for (const att of note.attachments) {
              const processed = await processNoteAttachment(
                help.display_id,
                att.attachment_url,
                att.name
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
        }
        console.log(`✔ Migrated Ticket ${help.id} → New:`);
        successList.push({ oldId: help.display_id, newId: response.data.id });
        saveJsonArray("results/success.json", successList);
      } catch (error) {
        console.log(error || error);
        console.log(`✖ Failed Ticket ${ticket.id}`);
        failedList.push(error);
        saveJsonArray("results/failed.json", failedList);
      }
    }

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
    console.log("✔ Migration completed. Failed list saved to failed.json");
  }
}
runMigration();
