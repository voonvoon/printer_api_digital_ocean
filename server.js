const express = require("express");
const bodyParser = require("body-parser");
const WebSocket = require("ws");

const app = express();
const port = 3000;

// Middleware to process incoming requests with binary data
app.use(bodyParser.raw({ type: "application/octet-stream" }));

// In-memory job queue
const jobQueue = [];
let processing = false; // Flag to indicate if the queue is being processed

// WebSocket server
const wss = new WebSocket.Server({ noServer: true }); //not create its own HTTP server, use the existing HTTP server for upgrades

wss.on("connection", (ws) => {
  console.log("Client connected to WebSocket edited: 12/5");

  // Start processing the queue when a client connects
  //sendPendingJobs(ws); //no need since now client send 'reconnected' job to server instead.

  // Handle acknowledgment from the client
  ws.on("message", (message) => {
    try {
      const data = JSON.parse(message);
      if (data.type === "ack" && data.jobId) {
        console.log(`Acknowledgment received for job-edited: 12/5: ${data.jobId}`);
        // Remove the acknowledged job from the queue
        const index = jobQueue.findIndex((job) => job.id === data.jobId);
        if (index !== -1) {
          jobQueue.splice(index, 1);
        }
      } else if (data.type === "reconnected") {
        console.log("Client reconnected. Sending pending jobs...");
        sendPendingJobs(ws); // Trigger pending jobs for the reconnected client
        console.log("Pending jobs successfully sent to reconnected client.");
      }
    } catch (err) {
      console.error("Error processing message from client:", err);
    }
  });

  // Handle client disconnection
  ws.on("close", () => {
    console.log("Client disconnected from WebSocket");
  });
});

// send hearbeat to client every 30 seconds
// no need cuz now client send ping job to server instead.

// const HEARTBEAT_INTERVAL = 30000; // 30 seconds

// function sendHeartbeat() {
//   wss.clients.forEach((client) => {
//     if (client.readyState === WebSocket.OPEN) {
//       client.send(JSON.stringify({ type: "heartbeat" }));
//     }
//   });
// }

// // Start the heartbeat interval
// setInterval(sendHeartbeat, HEARTBEAT_INTERVAL);

// Endpoint to receive print jobs
app.post("/print", (req, res) => {
  const job = {
    id: Date.now(), // Unique ID for the job
    data: req.body, // Raw ESC/POS data
  };
  console.log("Received job:", job);
  jobQueue.push(job);
  console.log("jobQueue-------------------->", jobQueue);

  // Notify WebSocket clients
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      const waitForProcessing = setInterval(() => {
        if (!processing) {
          clearInterval(waitForProcessing); // Stop checking once processing is false
          sendJobToClient(client, job); // Send the job
          console.log("Latest API job sent to client:", job.id);
        }
      }, 500); // Check every 100ms
    }
  });

  res.status(200).send("Job received");
});

// Function to send a job to the client
function sendJobToClient(client, job) {
  try {
    client.send(
      JSON.stringify({ type: "job", jobId: job.id, data: job.data }),
      (err) => {
        if (err) {
          console.error(`Error sending job ${job.id} to client:`, err);
        } else {
          console.log(`Job sent to client: ${job.id}`);
        }
      }
    );
  } catch (err) {
    console.error("Unexpected error sending job to client:", err);
  }
}

// Function to send all pending jobs to a client

function sendPendingJobs(client) {
  if (processing) return; // Exit if already processing
  if (jobQueue.length === 0) return; // Exit if no jobs are in the queue

  processing = true; // Set the flag to indicate processing has started

  const delay = 2000; // Delay in milliseconds
  const totalJobs = jobQueue.length; // Capture the initial length of the queue
  let processedJobs = 0; // Track the number of processed jobs

  jobQueue.forEach((job, index) => {
    setTimeout(() => {
      sendJobToClient(client, job);
      processedJobs++; // Increment the processed jobs counter
      console.log("processedJobs------------->", processedJobs);

      // If all jobs have been processed, clear the processing flag
      if (processedJobs === totalJobs) {
        processing = false;
        console.log("All jobs processed. Queue is now clear.");
        console.log("processing------------->", processing);
      }
    }, index * delay);
  });
}

// Start the server
const server = app.listen(port, () => {
  console.log(`API listening on port ${port}`);
});

// Upgrade HTTP server to WebSocket
server.on("upgrade", (request, socket, head) => {
  wss.handleUpgrade(request, socket, head, (ws) => {
    wss.emit("connection", ws, request);
  });
});


