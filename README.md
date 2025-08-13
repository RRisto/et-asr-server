## ET ASR server 

Uses `https://github.com/taltechnlp/est-asr-pipeline` to transcribe, this project takes care of sending works and getting the results

Usage:

- `docker pull alumae/est-asr-pipeline:0.1.4`
- `git clone https://github.com/taltechnlp/est-asr-pipeline` (outside this repo)
- in `docker-compose.yml` set est-asr-pipeline path: `- /mnt/c/Users/risto/projects/et-asr-pipeline:/repo:ro`
- in wsl also set outside docker symlink to pipeline project: `sudo ln -sf /mnt/c/Users/risto/projects/et-asr-pipeline /repo`
- `docker compose build`
- `docker compose up`
- Send file for transcription: `curl -F "file=@emt16k1.wav " http://localhost:8080/transcribe`
- Check progress: `curl http://localhost:8080/jobs/<uuid>`
- Check logs: `curl http://localhost:8080/jobs/<uuid>/log | tail -n 50`
- See result file names: `curl http://localhost:8080/jobs/<uuid>/files`
- Download file: `curl -L "http://localhost:8080/download?path=/data/out/<uuid>/results/<upload_filename>/<result_filename>" -o out.file`