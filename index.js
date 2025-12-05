import dotenv from "dotenv";
import axios from "axios";
import fs from "fs";
import path from "path";
import { parse } from "csv-parse/sync";
import FormData from "form-data";
import pLimit from "p-limit";
import { fileURLToPath } from "url";

dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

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
const companyMapping = loadMapping("company_mapping.csv");
const successList = loadChunkedJson("success", "success");
const failedList = loadChunkedJson("failed", "failed");
// const failedNotesList = loadChunkedJson("failedNotes", "failedNotes");
const notesList = loadChunkedJson("notes", "notes");
const successSet = new Set(successList.map((t) => t.oldId));
const failedSet = new Set(failedList.map((t) => t.display_id));

function loadMapping(csvFile) {
  const filePath = path.join("data", csvFile);

  if (!fs.existsSync(filePath)) {
    throw new Error(`Mapping file not found: ${filePath}`);
  }

  const content = fs.readFileSync(filePath, "utf8");

  const records = parse(content, {
    columns: true,
    skip_empty_lines: true,
    trim: true,
  });

  const map = {};

  for (const row of records) {
    if (!row.old || !row.new) continue;
    map[row.old] = row.new;
  }

  return map;
}

function loadChunkedJson(folder, baseName) {
  const dir = path.join("results", folder);
  if (!fs.existsSync(dir)) return [];

  const allFiles = fs
    .readdirSync(dir)
    .filter((f) => f.startsWith(baseName) && f.endsWith(".json"));

  let result = [];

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

function saveJsonArray(folder, baseName, arr) {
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

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
let rateLimitedUntil = 0;
let isProcessingQueue = false;
const rateLimitedQueue = [];

async function processRateLimitedQueue() {
  if (isProcessingQueue) return;
  isProcessingQueue = true;

  while (rateLimitedQueue.length > 0) {
    try {
      const now = Date.now();
      if (now < rateLimitedUntil) {
        const waitTime = rateLimitedUntil - now;
        console.log(`⏳ Waiting ${waitTime / 1000}s due to global rate limit`);
        await wait(waitTime);
      }

      const item = rateLimitedQueue.shift();
      if (!item) continue;

      let result;
      try {
        result = await item.fn(); // axios call
        item.resolve(result);
      } catch (err) {
        const status = err?.response?.status;

        if (status === 429 && item.attemptsLeft > 0) {
          const retryAfter =
            parseInt(err?.response?.headers["retry-after"]) || 5;
          const waitMs = (retryAfter + 5) * 1000;

          rateLimitedUntil = Date.now() + waitMs;

          item.attemptsLeft -= 1;
          rateLimitedQueue.push(item);
          continue;
        }

        // Hard fail
        item.reject(err);
      }
    } catch (fatalError) {
      // RESET QUEUE SO MIGRATION NEVER FREEZES
      isProcessingQueue = false;
      rateLimitedUntil = 0;
      setTimeout(processRateLimitedQueue, 50);
      return;
    }
  }

  isProcessingQueue = false;
}

async function safePost(url, payload, maxRetries = 5) {
  try {
    return await destChannelApi.post(url, payload);
  } catch (err) {
    if (err?.response?.status !== 429) throw err;

    const retryAfter = parseInt(err.response.headers["retry-after"]) || 5;
    const waitMs = (retryAfter + 5) * 1000;

    rateLimitedUntil = Math.max(rateLimitedUntil, Date.now() + waitMs);

    return new Promise((resolve, reject) => {
      rateLimitedQueue.push({
        fn: () => destChannelApi.post(url, payload),
        resolve,
        reject,
        attemptsLeft: maxRetries - 1,
        url,
      });

      processRateLimitedQueue();
    });
  }
}

function getMappedGroup(oldId) {
  if (!oldId) return null;
  return groupMapping[String(oldId)] ?? null;
}

function getMappedCompany(oldId) {
  if (!oldId) return null;
  return companyMapping[String(oldId)] ?? null;
}

async function getMappedRequester(oldId, contact) {
  try {
    if (!oldId) return null;
    const requesterId = requesterMapping[String(oldId)]?.trim();
    if (requesterId) {
      return requesterId;
    }
    const sourceRequester = contact;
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
      const filteredObject = {
        name: sourceRequester?.name,
        email: sourceRequester?.email,
        phone: sourceRequester?.phone,
        mobile: sourceRequester?.mobile,
        time_zone: sourceRequester?.time_zone,
        unique_external_id: sourceRequester?.unique_external_id,
        job_title: sourceRequester?.job_title,
      };
      filteredObject["tags"] = ["Test Contacts"];
      try {
        const createResponse = await destApi.post(`/contacts`, filteredObject);
        const newContactId = createResponse.data.id;
        return newContactId;
      } catch (err) {
        if (
          err.response?.data.description == "Validation failed" &&
          sourceRequester.email
        ) {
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
          }
          return null;
        } else throw err;
      }
      // appendMappingToCsv(
      //   "responder_mapping.csv",
      //   userId,
      //   newContactId,
      //   requesterMapping
      // );
    }
  } catch (error) {
    console.log(error?.response?.data || error);
    return null;
  }
}

async function getMappedResponder(oldId) {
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
      return null;
    }
    return destResponder.data[0].id;
  } catch (error) {
    return null;
  }
}

async function fetchLiveTicket(ticketId) {
  try {
    const res = await sourceAPI.get(
      `/tickets/${ticketId}?include=conversations`
    );
    return res.data;
  } catch (error) {
    return null;
  }
}

function ensureDir(dir) {
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

async function processAttachment(ticketId, url, filename, folderName) {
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
    return null;
  }
}

function toPositiveInt(value) {
  const num = Number(value);
  if (Number.isInteger(num) && num > 0) return num;
  return null;
}

function appendMappingToCsv(csvFile, oldId, newId, inMemoryMap) {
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
  } catch (err) {}
}

async function getContacId(userId, contact) {
  try {
    return (
      (await getMappedRequester(userId, contact)) ||
      (await getMappedResponder(userId))
    );
  } catch (error) {
    return null;
  }
}

async function processTickets(tickets) {
  console.log("✔ Starting ticket migration...");
  const limit = pLimit(150);

  const ticketsPromise = tickets.map((wrapper) =>
    limit(async () => {
      const ticket = wrapper.helpdesk_ticket;
      const help = ticket;
      const oldId = ticket.display_id;

      // Fast skip using Sets
      if (successSet.has(oldId)) {
        console.log(`⏩ Skipped (already migrated): ${oldId}`);
        return;
      }

      if (failedSet.has(oldId)) {
        console.log(`⏩ Skipped (previous failure): ${oldId}`);
        return;
      }

      try {
        const mappedGroup = getMappedGroup(help.group_id);
        const mappedRequester = await getMappedRequester(
          help.requester_id,
          help.requester
        );
        if (!mappedRequester) {
          throw `Requester Id is mandatory ${help.id}`;
        }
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
        const attachmentPayload = [];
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

        const tagName = (help.tags || []).map((t) => t.name ?? t);
        const tags = ["Full Migration", ...tagName];

        const groupId = toPositiveInt(mappedGroup);
        const requesterId = toPositiveInt(mappedRequester);
        const responderId = toPositiveInt(mappedResponder);

        const form = new FormData();
        form.append("subject", help.subject || "");
        form.append("description", help.description_html || "");
        form.append("source", String(2));
        form.append("status", String(help.status));
        form.append("priority", String(help.priority));

        if (groupId !== null) form.append("group_id", String(groupId));
        if (requesterId !== null)
          form.append("requester_id", String(requesterId));
        if (responderId !== null)
          form.append("responder_id", String(responderId));

        const isValidDate = (date) => !!date && !isNaN(Date.parse(date));
        if (isValidDate(help.created_at))
          form.append("created_at", help.created_at);
        if (isValidDate(help.updated_at))
          form.append("updated_at", help.updated_at);
        if (isValidDate(help.ticket_states?.closed_at))
          form.append("closed_at", help.ticket_states.closed_at);
        if (isValidDate(help.ticket_states?.resolved_at))
          form.append("resolved_at", help.ticket_states.resolved_at);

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
        successList.push({ oldId: oldId, newId: response.data.id });
        saveJsonArray("success", "success", successList);
        // Store notes payload in memory (NOT writing files here)
        const notePayload = {
          notes: liveTicket?.conversations || [],
          oldId: help.display_id,
          newId: response.data.id,
        };
        notesList.push(notePayload);
        saveJsonArray("notes", "notes", notesList);

        // const liveNotes = liveTicket?.conversations || [];
        // const failedNotes = [];

        // for (const note of liveNotes) {
        //   try {
        //     const noteAttachments = [];

        //     if (note.attachments?.length > 0) {
        //       for (const att of note.attachments) {
        //         const processed = await processAttachment(
        //           help.display_id,
        //           att.attachment_url,
        //           att.name,
        //           "notes"
        //         );

        //         if (processed) {
        //           noteAttachments.push({
        //             name: processed.filename,
        //             content: processed.file,
        //             content_type: att.content_type,
        //           });
        //         }
        //       }
        //     }
        //     const notesForm = new FormData();
        //     const responder = await getContacId(note.user_id, help.requester);
        //     notesForm.append("body", note.body || "");
        //     notesForm.append("private", "true");
        //     notesForm.append("user_id", String(responder));
        //     notesForm.append("created_at", note.created_at);
        //     notesForm.append("updated_at", note.updated_at);
        //     if (noteAttachments.length > 0) {
        //       for (const att of noteAttachments) {
        //         if (!att || (!att.file && !att.content)) continue;

        //         const base64 = att.file ?? att.content;
        //         if (!base64 || !att.name) continue;
        //         const fileBuffer = Buffer.from(base64, "base64");
        //         notesForm.append("attachments[]", fileBuffer, att.name);
        //       }
        //     }
        //     await safePost(`/tickets/${response.data.id}/notes`, notesForm);
        //   } catch (err) {
        //     failedNotes.push({
        //       note,
        //       error: err?.response?.data || err,
        //     });
        //   }
        // }
        console.log(`✔ Migrated Ticket ${help.id} → New:${response.data.id}`);
        // if (failedNotes.length > 0) {
        //   failedNotesList.push({
        //     oldTicketId: oldId,
        //     newTicketId: response.data.id,
        //     failed: failedNotes,
        //   });
        //   saveJsonArray("failedNotes", "failedNotes", failedNotesList);
        // }
      } catch (error) {
        const cause = error?.response?.data || error.reposnse || error;
        console.log(cause);
        console.log(`✖ Failed Ticket ${ticket.id}`);
        help["error"] = error;
        failedList.push(help);
        saveJsonArray("failed", "failed", failedList);
      }
    })
  );

  return Promise.all(ticketsPromise);
}

async function processFile(file) {
  const fullPath = path.join(folderPath, file);
  const raw = fs.readFileSync(fullPath, "utf8");
  const tickets = JSON.parse(raw);

  await processTickets(tickets);
}

const folderPath = path.join(__dirname, "tickets");
const jsonFiles = fs
  .readdirSync(folderPath)
  .filter((file) => file.endsWith(".json"));

async function runMigration() {
  const BATCH_SIZE = 4;

  for (let i = 0; i < jsonFiles.length; i += BATCH_SIZE) {
    const batch = jsonFiles.slice(i, i + BATCH_SIZE);

    console.log(`\n🚀 Starting batch:`, batch, "\n");

    await Promise.all(batch.map((file) => processFile(file)));

    console.log(`\n✔ Finished batch:`, batch, "\n");
  }

  console.log("🎉 ALL FILES MIGRATED");

  const success = loadChunkedJson("success", "success");
  const failed = loadChunkedJson("failed", "failed");

  console.log(
    `Total Processed:${success.length + failed.length} \n Success:${
      success.length
    }\n Failed:${failed.length}`
  );

  // Cleanup folders
  const deleteFolderRecursive = (folderPath) => {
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
}

runMigration();
//Need to process the set 2 because of network connection 2000 datas failed, need to check for priority
//Need to process the updated contact of the set 1 also

//Set 1 => 0-9
//Set 2 => 10-26
//Set 3 => 27-40
//Set 4 => 41-55
//Set 5 => 56-70
//Set 6 => 71 - 85
//Set 7 => 86-100
//Set 8 => 101-115
//Set 9 => 116-130
//Set 10 => 131-145
//Set 11 => 146-160
//Set 12 => 161-162
//Set 13 => 163-175 //Duplicates needed to check
//Set 14 => 176-190 => Success not added but created successfully
//Set 15 => 191-205
//Set 16 => 206-227
//Set 17 => 228-277
//Set 18 => 278-378

//Possible Duplicate 27009511189
//Note need to add for 75603
