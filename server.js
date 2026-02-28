
const express = require('express')
const app = express()
const fs = require('fs')
const { Server } = require('socket.io')
const http = require('http')
const { Readable } = require('stream')
const cors = require('cors')
const { default: axios } = require('axios')
const {S3Client, PutObjectCommand, DeleteObjectCommand, HeadObjectCommand} = require('@aws-sdk/client-s3')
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
        origin: [process.env.ELECTRON_HOST, 'http://localhost:3000'],
        methods: ['GET', 'POST'],
        credentials: true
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

        // check if data.userId is available
        if(!data.userId || data.userId === 'undefined'){
            return console.log("🔴 Error: userId (prisma user id) is missing in socket activity ")
        }
        try{

        
        recordedChunks = []
        fs.readFile('temp_upload/'+ data.filename, async (error, file) => {
            // try{
                
                const processing = await axios.post(
                    `${process.env.NEXT_API_HOST}recording/${data.userId}/processing`,
                    { filename: data.filename }
                )
                if(processing.data.status !== 200) return console.log("🔴 Something went wrong with creating the processing file", error)
            // } catch(error){
            //     console.error("🔴 Next.js API failed, but I'm staying alive!");
            //     console.log(error.response?.data); // See the Prisma error here
            //     return; // Stop processing this video, but don't crash the server
            // }
            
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
                try{
                    const stopProcessing = await axios.post(
                        `${process.env.NEXT_API_HOST}recording/${data.userId}/complete`,
                        { filename: data.filename }
                    )
                    
                        
                    if(stopProcessing.status === 200){

                        // intimating frontend to stop processing after completion
                        socket.emit('video-processed', { success: true })

                        
                        fs.unlink('temp_upload/'+data.filename, (err) => {
                            if(!err) console.log(data.filename + " " + '🟢 deleted successfully from local temp folder')
                            })
                    }
                    
                } catch(error) {
                    console.error("🔴 Next.js 'Complete' API failed:");
                    // This line prevents the "triggerUncaughtException" crash
                    console.error(error.response?.data || error.message);
                }
 
            } else {
                console.log('🔴 Error: Upload Failes! process aborted')
            }
        })

        } catch (error){
            console.error("🔴 Next.js API failed:", error.response?.data || error.message)
        }
    })

    // for delete
    socket.on('delete-video', async (data) => {
        console.log('🗑️ Verifying and deleting :', data.filename, data.videoId, data.userId);

        try{
            const s3Key = data.filename.replace(/^\/+/,'');
            // verify file exists in S3
            const headParams = {
                Bucket: process.env.BUCKET_NAME,
                Key: s3Key,
            };

            try{
                await s3.send( new HeadObjectCommand(headParams));
                console.log('🔍 File verified in S3.')
            } catch (headError) {
                if(headError.name == 'NotFound' || headError.$metadata?.httpStatusCode === 404) {
                    console.warn('⚠️ File not found in S3, proceeding to DB cleanup only.');
                    // You might still want to delete from DB if S3 is out of sync

                } else {
                    throw headError; // Rethrow other AWS errors
                }
            }
        

        try {
            // Delete from Amazon S3
            const deleteCommand = new DeleteObjectCommand({
                Bucket: process.env.BUCKET_NAME,
                Key: data.filename,
            });

            await s3.send(deleteCommand)
            console.log(`✅ Deleted ${s3Key} from S3`)

            // Update Database via Next.js API
            const dbResponse = await axios.delete(
                `${process.env.NEXT_API_HOST}recording/${data.userId}/delete`,
                { data: {
                    videoId: data.videoId,
                    userId: data.userId
                }}
            );

            if(dbResponse.data.status === 200){
                socket.emit('video-deleted', { success: true, filename: data.filename, videoId: data.videoId, userId: data.userId})
            } else {
                console.error('🔴 Database deletion failed:', dbResponse.data.message)
            }
        } 
        catch (error) {
            console.error('🔴 Error during deletion:', error.message);
            socket.emit('video-deleted', { success: false, error: error.message });
        }
        } catch (error) {
            console.error('🔴 Deletion failed:', error.message);
            socket.emit('video-deleted', {
                success: false,
                error: error.message || 'Failed to complete deletion'
            })
        }
    })

    socket.on('disconnect', async (data) => {
        console.log('🟢 Socket.id is disconnected 🟢', socket.id)
    })
})

server.listen(5000, () => {
    console.log('🟢 Listening to port 5000 🟢')
})