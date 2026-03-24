const http = require("http");
const { json } = require("stream/consumers");
const fs = require("fs");
const zlib = require("zlib");
const { pipeline } = require("stream");

// 1. Read file in chunks

console.log("---- Reading File in Chunks ----");

const readable1 = fs.createReadStream("./big.txt", {
  encoding: "utf-8",
  highWaterMark: 16,
});

readable1.on("data", (chunk) => {
  console.log("Chunk:", chunk);
});

readable1.on("end", () => {
  console.log("Finished reading big.txt\n");
});

// 2. Copy file using streams

console.log("---- Copy File ----");

const readable2 = fs.createReadStream("./source.txt");
const writable2 = fs.createWriteStream("./dest.txt");

readable2.pipe(writable2);

writable2.on("finish", () => {
  console.log("File copied successfully\n");
});

// 3. Pipeline (compress file)
console.log("---- Compress File ----");

const readable3 = fs.createReadStream("./data.txt");
const gzip = zlib.createGzip();
const writable3 = fs.createWriteStream("./data.txt.gz");

pipeline(readable3, gzip, writable3, (err) => {
  if (err) {
    console.error("Compression failed:", err);
  } else {
    console.log("File compressed successfully");
  }
});

let users = [
  { id: 1, name: "omar", age: 20, gender: "Male", email: "omar@gmail.com" },
  { id: 2, name: "Laila", age: 20, gender: "Female", email: "omar@gmail.com" },
];

const server = http.createServer((req, res) => {
  const { method, url } = req;
  if (method === "GET" && url === "/users") {
    res.writeHead(201, { "Content-Type": "application/json" });
    res.end(JSON.stringify(users));
  } else if (method === "POST" && url === "/users") {
    let body = "";
    req.on("data", (chunks) => {
      body += chunks;
    });
    req.on("end", () => {
      console.log(body);
      console.log("User Added Successfuly");
      const NewUser = JSON.parse(body);
      users.push(NewUser);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(NewUser));
    });
  } else if (method === "GET" && url.startsWith("/users/")) {
    const id = url.split("/")[2];
    const user = users.find((user) => user.id == id);
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(user));
  } else if (method === "PUT" && url.startsWith("/users/")) {
    const id = url.split("/")[2];
    let body = "";

    req.on("data", (chunks) => {
      body += chunks;
    });

    req.on("end", () => {
      const data = JSON.parse(body);

      const user = users.find((user) => user.id == id);

      const { name, email, age } = data;

      if (name) user.name = name;
      if (email) user.email = email;
      if (age) user.age = age;

      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(user));
    });
  } else if (method === "DELETE" && url.startsWith("/users/")) {
    const id = Number(url.split("/")[2]);

    const index = users.findIndex((user) => user.id === id);

    if (index === -1) {
      res.writeHead(404, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ message: "User not found" }));
    }

    const deletedUser = users.splice(index, 1);

    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(deletedUser[0]));
  }
});

const PORT = 2000;
server.listen(PORT, () => {
  console.log(`Server is running on port:${PORT}`);
});

//
//Event Loop: Runs async callbacks when the call stack is empty.
//Libuv: Handles async I/O, event loop, and thread pool.
//Async handling: Tasks go to Libuv → results return via callbacks.
//Call Stack: Executes sync code. | Queue: stores callbacks. | Event Loop: moves them to stack.
//Thread Pool: Handles heavy tasks → set with UV_THREADPOOL_SIZE.
//Blocking vs Non-blocking: Blocking waits | Non-blocking continues
