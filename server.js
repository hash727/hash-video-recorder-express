
const express = require('express')
const app = express()
const fs = require('fs')
const { Server } = require('socket.io')
const http = require('http')
const { Readable } = require('stream')
const cors = require('cors')
const { default: axios } = require('axios')
const {S3Client, PutObjectCommand} = require('@aws-sdk/client-s3')
const OpenAI = require('openai')

const dotenv = require('dotenv')
dotenv.config()

const openai = new OpenAI({
    apiKey: process.env.OPEN_AI_KEY
})

const s3 = new S3Client({
    credentials:{
        accessKeyId: process.env.ACCESS_KEY,
        secretAccessKey: process.env.SECRET_KEY,
    },
    region: process.env.BUCKET_REGION,
})
const server = http.createServer(app)
console.log(process.env.ELECTRON_HOST)

app.use(cors())

const io = new Server(server, {
    cors: {
        origin: process.env.ELECTRON_HOST,
        methods: ['GET', 'POST']
    },
})

let recordedChunks = [];

io.on('connection', (socket) => {
    console.log('🟢 Socket is connected 🟢', socket.id)
    /*
    socket.on('video-chunks', async (data) => {
        console.log('🟢 Video chunks sent 🟢', data)
        const writestream = fs.createWriteStream('temp_upload/'+ data.filename)
        recordedChunks.push(data.chunks)
        const videoBlob = new Blob(recordedChunks, {
            type: 'video/webm; codecs=vp9',
        })
        const buffer = Buffer.from(await videoBlob.arrayBuffer())
        const readstream = Readable.from(buffer)
        readstream.pipe(writestream).on('finish', () => {
            console.log('🟢 Chunk Saved')
        })
    }) */

    socket.on('video-chunks', (data) =>{
        console.log(' Receiving chunk for:', data.filename)

        const filePath = `temp_upload/${data.filename}`;

        // Convert the incoming ArrayBuffer directly to a Node.js Buffer
        const buffer = Buffer.from(data.chunks);

        // Appedn the bytes to the end of the file
        // This keeps the file size small in RAM and preserves the order
        fs.appendFile(filePath, buffer, (err) => {
            if(err){
                console.error(" Error saving chunk:", err)
            }else {
                console.log(` Chunk Saved: ${buffer.length} bytes appended to ${data.filename}`)
            }
        })
    })

    socket.on('process-video', async (data) => {
        console.log('🟢Processing video.... 🟢', data)
        recordedChunks = []
        fs.readFile('temp_upload/'+ data.filename, async (error, file) => {
            const processing = await axios.post(
                `${process.env.NEXT_API_HOST}recording/${data.userId}/processing`,
                { filename: data.filename }
            )
            if(processing.data.status !== 200) return console.log("🔴 Something went wrong with creating the processing file", error)
            
            const Key = data.filename
            const Bucket = process.env.BUCKET_NAME
            const ContentType = 'video/webm'
            const command = new PutObjectCommand({
                Key,
                Bucket,
                ContentType,
                Body: file,
            })

            const fileStatus = await s3.send(command)

            // Ai related stuff. openai and whisperAi
            if(fileStatus['$metadata'].httpStatusCode===200){
                console.log('🟢 Video Uploaded to AWS')

                if(processing.data.plan === 'PRO'){
                    fs.stat('temp_upload/'+data.filename, async (err, stat) => {
                        if(!err){
                            // ShisperAi transcription restriction 25MB
                            if(stat.size < 25000000){

                                // if Open Ai is subscribed  then uncomment below lines
                                // const transcription = await openai.audio.transcriptions.create({
                                //     file: fs.createReadStream(`temp_upload/${data.filename}`),
                                //     model: 'whisper-1',
                                // })

                                // to generate transcription locally
                                const transcription = { 
                                    text: "This is a local mock transcription. OpenAI was skipped to save credits." 
                                };

                                if(transcription){
                                    //this part is to generate title and summary via open AI needs subscription
                                   /* const completion = await openai.chat.completions.create({
                                        model: 'gpt-3.5-turbo-1106',
                                        response_format: { type: 'json_object'},
                                        messages: [
                                            {
                                                role: 'system',
                                                content: `You are going to generate a title and a nice description using speech to text transcription provided: transcription(${transcription}) and then return it in json format as {"title": <the title you gave>, "summary": <the summary you created>}`,
                                            },
                                            {
                                                role: 'user',
                                                cotent: `Transcription: ${transcription.text}.
                                                Return a JSON object with the following keys: "title" and "summary".`
                                            }
                                        ],
                                    }) */

                                    // locally generated title and summary
                                    const completion = JSON.stringify({
                                        title: `Video: ${data.filename.substring(0, 10)}...`,
                                        summary: "Transcription processed locally without AI summary."
                                    })

                                    const titleAndSummaryGenerated = await axios.post(
                                        `${process.env.NEXT_API_HOST}recording/${data.userId}/transcribe`,
                                        {
                                            filename: data.filename,
                                            // if Open Ai subscribed
                                            // content: completion.choices[0].message.content,
                                            content: completion,

                                            // if OpenAi
                                            // transcript: transcription,

                                            //local gen.
                                            transcript: transcription.text,
                                        }

                                    )

                                    if(titleAndSummaryGenerated.status !==200){
                                        console.log('🔴 Error: Something went wrong when creating the title and description')
                                    }
                                    
                                }
                            }
                        }
                    })
                }
                const stopProcessing = await axios.post(
                    `${process.env.NEXT_API_HOST}recording/${data.userId}/complete`,
                    { filename: data.filename }
                )
                if(stopProcessing.data.status !== 200){
                    console.log('🔴 Error: Something went wrong when stopping the process and trying to complete the processing')

                    if(stopProcessing.status === 200){
                        fs.unlink('temp_upload/'+data.filename, (err) => {
                            if(!err) console.log(data.filename + " " + '🟢 deleted successfully')
                        })
                    }
                } 
 
            } else {
                console.log('🔴 Error: Upload Failes! process aborted')
            }
        })
    })

    socket.on('disconnect', async (data) => {
        console.log('🟢 Socket.id is disconnected 🟢', socket.id)
    })
})

server.listen(5000, () => {
    console.log('🟢 Listening to port 5000 🟢')
})